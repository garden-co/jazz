import { createOpenTransactionId, StreamingPublicationTimeoutError } from "../client.js";
import type { ClientMigrations } from "../client-migrations.js";
import { EncryptionError, type Encryption, type EncryptionNative } from "../../encryption/index.js";
import {
  servePrivateStore,
  type PrivateStore,
  type StoreTarget,
} from "../../encryption/private-store.js";
import { pendingSpace, retryAfterKey } from "../../encryption/key-retry.js";
import { plainSchema, type PlainEntries } from "../../encryption/plain-schema.js";
import { SpaceUse, type SubscriptionSpaceUse } from "../../encryption/space-use.js";
import { withUnreadable, type UnreadableRow } from "../../encryption/unreadable.js";
import { withAnsweredAt } from "../as-of.js";
import { streamingChunks } from "../streaming-source.js";
import { isHistoryTable, resolveQueryTable } from "../history-relation.js";
import { AuxiliaryReceiveDeadline } from "./auxiliary-receive-deadline.js";
import { Utf8Decoder } from "../utf8.js";
import { parseSnapshotRef, UnsupportedSnapshotError, type SnapshotRef } from "../snapshot-ref.js";
import { isAuthorityChangedError, upstreamRefusalError } from "../authority-changed-error.js";
import { CoreTickFailedError, isCoreTickFailedError } from "../core-tick-failed-error.js";
import { formatUuid, parseUuidBytes } from "../hex.js";

export { formatUuid };
import { runtimeConnectionIncarnation, runtimeRandomBytes } from "../runtime-entropy.js";
import { stripColumnQualifier } from "../query-column-name.js";
import { writeRow } from "../write-row.js";
import { assertBacklogRows } from "../backlog-rows.js";
import { RemoteLinkStatePublisher, type RemoteLinkState } from "../remote-link-state.js";
import {
  CONNECTED,
  CONNECTING,
  DerivedStatePublisher,
  LOCAL_ONLY,
  linkStatusFromUpstream,
  linkFailureOf,
  NO_UPLOADS,
  offlineLink,
  stoppedLink,
  sameLinkStatus,
  sameUploadStatus,
  type LinkFailure,
  type LinkStatus,
  type Transfer,
  type TransferProgress,
  type UploadStatus,
} from "../sync-status.js";
import type {
  ColumnDescriptor,
  ColumnType,
  InsertValues,
  NativeTerminalBytes,
  NativeTerminalOperation,
  RuntimeSubscriptionDelta,
  RuntimeTerminalOperation,
  RuntimeValueSplice,
  TablePolicies,
  Value,
  WasmRow,
  WasmSchema,
} from "../../drivers/types.js";
import { serializeRuntimeSchema } from "../../drivers/schema-wire.js";
import { parseRelationQueryJsonLossless } from "../../ir.js";
import type {
  TxId,
  InsertResult,
  MutationErrorEvent,
  MutationErrorListenerOptions,
  MutationResult,
  OpenTransactionId,
  ExplainedRows,
  PermissionAdvice,
  Runtime,
  RuntimeWriteWaitOptions,
  StreamingInsertResult,
  StreamingMutationKind,
  StreamingValueSource,
  TransactionKind,
} from "../client.js";
import type { Session } from "../context.js";
import { SYSTEM_AUTHOR_ID } from "../system-identity.js";
import {
  LOCAL_FIRST_JWT_ISSUER,
  SYSTEM_SESSION_ISSUER,
  TRUSTED_RESERVED_SESSION_TOKEN_FIELD,
  isReservedJazzIssuer,
  isTrustedReservedSession,
  trustedReservedSessionToken,
} from "../client-session.js";
import {
  authorBytesForSession,
  validateStructuredAuthorValue,
  isUsableSubject,
  parseCanonicalAuthorSubject,
} from "../author-id.js";
import {
  PostcardReader,
  PostcardWriter,
  openConfig,
  nativeRowDescriptorPublicName,
  queryWithPredicates,
  readNativeRowBatch,
  readNativeRelationSubscriptionSnapshot,
  readNativeSubscriptionDelta,
  type NativeRelationSubscriptionSnapshot,
  type NativeRowBatch,
  type NativeSplice,
  type NativeSubscriptionDelta,
  type NativeSelfSignedClientProof,
  type QueryArraySubquery,
  type DescriptorField,
  type QueryLiteral,
  type QueryOrder,
  type QueryPartialSelect,
  type QueryPredicate,
  type QueryPredicateOp,
  type ValueType,
  clientMigrationsBytes,
} from "./native-codec.js";
import { exactSignedI64 } from "./exact-integer.js";
import { encodeSchema } from "./schema-codec.js";
import { nativeRowFieldPlanCacheKey } from "./native-row-descriptor-key.js";
import {
  nativeCoreErrorCode,
  nativeCoreErrorReason,
  runtimeClosedError,
  type NativeCoreErrorReason,
} from "./native-error-code.js";
import { asUnsupportedStorageCodecsError } from "../unsupported-storage-codecs-error.js";
import {
  WebSocketCarrier,
  WIRE_PROTOCOL_VERSION,
  isReconnectLaterWireError,
  isLocalProtocolWireError,
  isSocketDropWireError,
  normalizeBackendWebSocketAuth,
  peerIdentityForWebSocketAuth,
  policyClaimsForAdmittedWebSocket,
  webSocketAuthNamesPrincipal,
  type WebSocketConstructor,
  type WebSocketNegotiation,
  type WireError,
} from "./websocket.js";
import { endsVerificationWait, isRenewableAuthFailure, mapAuthReason } from "../auth-state.js";
import {
  createRecord,
  createRecordValueDecoder,
  decodeNativeTerminalRow,
  decodeNativeRowValues,
  encodeNativeColumnValue,
  encodeNativeNullValue,
  logicalStorageColumns,
  namedValues,
  nativeFixedValueSize,
  storageColumnTypeToValueType,
  storageColumnValueType,
  withValuesByColumn,
  writeDescriptor,
} from "./native-row-codec.js";
import { HIDDEN_INCLUDE_COLUMN_PREFIX } from "../select-projection.js";
import {
  isPermissionIntrospectionColumn,
  isProvenanceMagicColumn,
  magicColumnType,
} from "../../magic-columns.js";

export { encodeSchema } from "./schema-codec.js";
const MAX_CANONICAL_SIGNED_I64_LENGTH = 20;
const CANONICAL_SIGNED_I64_DECIMAL = /^(?:0|[1-9][0-9]*|-[1-9][0-9]*)$/;

/** The longest an idle pending read sleeps between polls when no work wakes it. */
const PENDING_READ_MAX_IDLE_MS = 50;
const REMOTE_LINK_HINTS: Record<RemoteLinkState, string> = {
  none: "none",
  connecting: "attempting",
  connected: "live",
  unavailable: "failed",
};
const NATIVE_LINK_POLL_MS = 250;
const ENCRYPTION_SHUTDOWN_TIMEOUT_MS = 1_000;

// Amortize scheduler overhead without allowing a ready evaluator to monopolize
// the browser task queue. Transport pumps never add a second inner tick loop.
const MAX_CORE_TICKS_PER_TURN = 4;

type ReadAuthorizationHost = "client-local" | "trusted-serving";
/**
 * The adapter selects one of three non-interchangeable authorization contexts.
 * This is an adapter-private capability choice, never wire/session data:
 * callers can supply a public session, but cannot name backend authority or
 * turn a client-local read into an authority read.
 */
type NativeReadContext =
  | { readonly kind: "client-local" }
  | {
      readonly kind: "session-authority";
      readonly identity: Uint8Array;
      readonly claims?: Record<string, unknown>;
    }
  | { readonly kind: "backend-authority" };
type NativeQueryInput = Uint8Array;
type CoreTickWake = "immediate" | "deferred" | "after-current-turn" | `after:${number}`;

type NativeDbConstructor = {
  openMemory(schema: Uint8Array, config: Uint8Array): NativeDb;
  openMemoryAsBackend?(schema: Uint8Array, config: Uint8Array): NativeDb;
  openPersistent?(dataPath: string, schema: Uint8Array, config: Uint8Array): NativeDb;
  openPersistentAsBackend?(dataPath: string, schema: Uint8Array, config: Uint8Array): NativeDb;
  openMemoryWithSelfSignedProof?(
    schema: Uint8Array,
    config: Uint8Array,
    token: string,
    appId: string,
    claimedAuthor: string,
    founding?: string,
    publishedKey?: Uint8Array,
  ): NativeDb;
  openPersistentWithSelfSignedProof?(
    dataPath: string,
    schema: Uint8Array,
    config: Uint8Array,
    token: string,
    appId: string,
    claimedAuthor: string,
    founding?: string,
    publishedKey?: Uint8Array,
  ): NativeDb;
  openMemoryAsBackendKeyless?(
    schema: Uint8Array,
    config: Uint8Array,
    bindings: string,
    appId: string,
    environment: string,
  ): NativeDb;
  openMemoryKeyless?(
    schema: Uint8Array,
    config: Uint8Array,
    bindings: string,
    appId: string,
    environment: string,
    proof: NativeSelfSignedClientProof | null,
  ): NativeDb;
  openPersistentAsBackendKeyless?(
    dataPath: string,
    schema: Uint8Array,
    config: Uint8Array,
    bindings: string,
    appId: string,
    environment: string,
  ): NativeDb;
  openMemoryEncrypted?(
    schema: Uint8Array,
    config: Uint8Array,
    runtime: unknown,
    proof?: EncryptedOpenProof | null,
  ): NativeDb;
  openPersistentEncrypted?(
    dataPath: string,
    schema: Uint8Array,
    config: Uint8Array,
    runtime: unknown,
    proof?: EncryptedOpenProof | null,
  ): NativeDb;
};

/**
 * The device proof an encrypted open checks: `appId`, the audience the token
 * is verified for (else the runtime's app id, its encryption domain), and
 * `founding`, the app id the claimed author's account was founded under.
 */
type EncryptedOpenProof = {
  token: string;
  claimedAuthor: string;
  appId?: string;
  founding?: string;
  publishedKey?: Uint8Array;
};

/**
 * The end-to-end encryption runtime a Node host built for the app (over the
 * private store the app supplied) and the app's side of it.
 */
export type NativeEncryptionOptions = {
  /** The native `EncryptionRuntime`, built and ready. */
  runtime: StoreTarget;
  store: PrivateStore;
  /** Builds the device's public handle. The keyless broker has no handle. */
  createHandle: EncryptionHandleFactory;
};

type EncryptionHandleFactory = (
  native: EncryptionNative,
  stateChanges: ReturnType<typeof servePrivateStore>["onStateChange"],
) => Encryption;

/** What a database that has the runtime installed adds to the native calls. */
type NativeEncryptionDb = EncryptionNative & {
  encryptionUseSpace(table: string, id: string, open: boolean): void;
  encryptionSpaces(): string;
  encryptionSetOnline(online: boolean): void;
};

type NativeWriteOptions = {
  author?: Uint8Array;
  attribution?: Uint8Array;
  updatedAtMs?: number;
};

type PendingNativeRead = {
  poll(): Uint8Array | null;
  cancel(): void;
  /** A one-shot read's rows left out as undecryptable, as JSON (see {@link UnreadableRow}). */
  unreadable?(): string | null;
  /** The position a read of the past was answered at; null for a read of the present. */
  answeredAt?(): number | null;
};
type NativeReadResult = Uint8Array | PendingNativeRead;
/** Told what a finished read left out, and where a read of the past was answered. */
type ReadOutcome = (unreadable: UnreadableRow[] | null, answeredAt: number | null) => void;
type PendingNativeSubscriptionBatch = { retryAfterMs?(): number | null };
type PendingNativePermissionAdvice = {
  poll(): string | null;
  cancel(): void;
};

function isPendingNativeRead(value: unknown): value is PendingNativeRead {
  return typeof (value as PendingNativeRead | null)?.poll === "function";
}

function requireNativeWrite(value: unknown): Write {
  if (!value || value instanceof Uint8Array) {
    throw new Error("Native runtime direct mutation did not return a write receipt");
  }
  return value as Write;
}

function isPendingNativePermissionAdvice(value: unknown): value is PendingNativePermissionAdvice {
  const candidate = value as PendingNativePermissionAdvice | null;
  return typeof candidate?.poll === "function" && typeof candidate.cancel === "function";
}

type NativeInsertOptions = NativeWriteOptions & {
  rowId?: Uint8Array;
  branch?: unknown;
  addCreatorAsMember?: boolean;
};

type NativeUpdateOptions = NativeWriteOptions & {
  head?: unknown;
  base?: unknown;
};

type NativeUpsertOptions = NativeUpdateOptions;

type NativeDeleteOptions = NativeUpdateOptions;
type NativeRestoreOptions = NativeWriteOptions & {
  branch?: unknown;
};

type NativeDb = {
  tableIdentity?(table: string): string;
  captureSnapshot?(): NativeReadResult | Promise<NativeReadResult>;
  /** A thin session's transaction request, as its backend's client serves it. */
  serveThinTransaction?(request: Uint8Array): NativeReadResult;
  /** End the thin session's open transactions. */
  releaseThinTransactions?(): NativeReadResult;
  /** WASM settles its promise-shaped wait early once `cancelled` settles. */
  waitForPendingWrites?(
    tier: string,
    cancelled?: Promise<void>,
    /** WASM: wait as `waitForSync` (see `waitForSync` below). */
    forSync?: boolean,
  ): NativeReadResult | Promise<NativeReadResult | void>;
  /**
   * NAPI: `waitForSync` for `writer`'s writes (a trusted session's author,
   * or none for the database's own), failing also with a rejection of
   * theirs that settled before and no wait reported.
   */
  waitForSync?(
    tier: string,
    writer?: Uint8Array | null,
    /** WASM: settling it stops the wait (napi ignores it). */
    cancelled?: Promise<void>,
  ): NativeReadResult | Promise<NativeReadResult | void>;
  // Native runtime adapters may close synchronously or asynchronously and may
  // report whether they transitioned state. The adapter awaits either form and
  // owns idempotence, so callers never observe that implementation detail.
  close?(): void | boolean | Promise<void | boolean>;
  /** Native foreground capabilities are bound to admission-time auth. */
  rejectAuthUpdate?(): never;
  isNativeForegroundClosed?(): boolean;
  disconnectNativeUpstream?(): void;
  reconnectNativeUpstream?(): void;
  /** Tell the core Db what the host knows about its path to the server. */
  setRemoteLinkHint?(state: string): void;
  /** Tell the core Db whether this runtime is connecting its server link now. */
  setUpstreamConnecting?(connecting: boolean): void;
  /** A fresh upstream link machine for this runtime's server WebSocket. */
  createUpstreamLink?(seed: number): NativeUpstreamLink;
  /** How many local commits still wait for the server's verdict. */
  /** This store's uploads; see {@link UploadStatus}. */
  uploadStatus?(): UploadStatus;
  /** Every upload of large values under way, and the few that finished last. */
  transfers?(): Transfer[];
  /** Call `callback` with the uploads whose progress changed; returns an id. */
  subscribeTransfers?(callback: (transfers: Transfer[]) => void): number;
  unsubscribeTransfers?(id: number): void;
  /**
   * Watch the download of a value (row id's 16 bytes): an id for
   * `unwatchDownload`, or `null` for a value held inline.
   */
  watchDownload?(
    table: string,
    rowId: Uint8Array,
    column: string,
  ): number | null | Promise<number | null>;
  unwatchDownload?(id: number): void;
  /** Keep `columns` of every row the postcard query matches offline; the keep's id. */
  keepOfflineQuery?(query: NativeQueryInput, columns: string[]): number | Promise<number>;
  releaseOffline?(id: number): void | Promise<void>;
  keptProgress?(id: number): TransferProgress | null | Promise<TransferProgress | null>;
  /** Ids of `table`'s rows with an undecided write; `null` when the host cannot tell. */
  pendingUploadRows?(table: string): string[] | null;
  /**
   * A React Native foreground's scope store, deleted by its native relay
   * (see `NativeForegroundDb.deleteNativeStore`), with the writes it dropped.
   */
  deleteNativeStore?(): { pendingUploads: number };
  nativeConnectionStatus?(): {
    configured: boolean;
    explicitlyOffline: boolean;
    connected: boolean;
    /** The upstream refused the scope's credential, with its reason. */
    authRejected?: string | null;
  };
  registerSchema(schema: Uint8Array, migrations?: Uint8Array): NativeDb;
  /** Browser WASM only: see `NativeRuntimeAdapter.admitSiblingBuild`. */
  admitSiblingBuild?(schema: Uint8Array, migrations?: Uint8Array): void;
  beginTransaction(
    openTransactionId: string,
    kind: TransactionKind,
    author?: Uint8Array,
    attribution?: Uint8Array,
  ): void;
  commitTransaction(openTransactionId: string, kind?: TransactionKind): Write;
  rollbackTransaction(openTransactionId: string): void;
  all(
    query: Uint8Array,
    opts: unknown,
    openTransactionId?: OpenTransactionId,
    author?: Uint8Array,
    claims?: Record<string, unknown>,
  ): NativeReadResult | Promise<NativeReadResult>;
  admitLocalFirstSession?(
    token: string,
    appId: string,
    claimedAuthor: string,
    founding?: string | null,
    publishedKey?: Uint8Array | null,
  ): void;
  setSessionClaims?(claims: Record<string, unknown> | undefined | null): void | Promise<void>;
  setIdentityClaims?(author: Uint8Array, claims: Record<string, unknown> | undefined | null): void;
  /** Native bindings answer synchronously; the browser binding resolves on the event loop. */
  foregroundTxTimeHighWater?(): bigint | Promise<bigint>;
  seedForegroundTxTimeHighWater?(highWater: bigint): void;
  /** A pool whose single `drain()` reads every subscription that joined it. */
  createSubscriptionPool?(): SubscriptionPool;
  subscribe?(
    query: Uint8Array,
    opts: unknown,
    author?: Uint8Array,
    claims?: Record<string, unknown>,
  ):
    | ReadableStream<unknown>
    | Subscription
    | PendingNativeOperation<ReadableStream<unknown> | Subscription>;
  insert(table: string, cells: Uint8Array, options?: NativeInsertOptions): Write;
  insertInTransaction(
    openTransactionId: OpenTransactionId,
    table: string,
    cells: Uint8Array,
    options?: NativeInsertOptions,
  ): Uint8Array;
  update(table: string, rowId: Uint8Array, patch: Uint8Array, options?: NativeUpdateOptions): Write;
  updateInTransaction(
    openTransactionId: OpenTransactionId,
    table: string,
    rowId: Uint8Array,
    patch: Uint8Array,
    options?: NativeUpdateOptions,
  ): void;
  upsert(table: string, rowId: Uint8Array, cells: Uint8Array, options?: NativeUpsertOptions): Write;
  upsertInTransaction(
    openTransactionId: OpenTransactionId,
    table: string,
    rowId: Uint8Array,
    cells: Uint8Array,
    options?: NativeUpsertOptions,
  ): void;
  delete(table: string, rowId: Uint8Array, options?: NativeDeleteOptions): Write;
  deleteInTransaction(
    openTransactionId: OpenTransactionId,
    table: string,
    rowId: Uint8Array,
    options?: NativeDeleteOptions,
  ): void;
  restore(
    table: string,
    rowId: Uint8Array,
    cells: Uint8Array,
    options?: NativeRestoreOptions,
  ): Write;
  restoreInTransaction(
    openTransactionId: OpenTransactionId,
    table: string,
    rowId: Uint8Array,
    cells: Uint8Array,
    options?: NativeRestoreOptions,
  ): void;
  beginStreamingMutation?(
    table: string,
    rowId: Uint8Array,
    cells: Uint8Array,
    column: string,
    mutation?: StreamingMutationKind,
    author?: Uint8Array,
    attribution?: Uint8Array,
    updatedAtMs?: number,
    head?: unknown,
    base?: unknown,
    transaction?: OpenTransactionId,
    addCreatorAsMember?: boolean,
  ): NativeStreamingMutation;
  requestInsertPermissionAdvice?(
    table: string,
    cells: Uint8Array,
    author?: Uint8Array,
    claims?: Record<string, unknown>,
  ): NativePermissionAdviceResult;
  requestReadPermissionAdvice?(
    table: string,
    rowId: Uint8Array,
    author?: Uint8Array,
    claims?: Record<string, unknown>,
  ): NativePermissionAdviceResult;
  explainReadClauses?(
    table: string,
    rows: string[],
    author: Uint8Array,
    claims?: Record<string, unknown>,
  ): ExplainedRows;
  requestUpdatePermissionAdvice?(
    table: string,
    rowId: Uint8Array,
    patch: Uint8Array,
    author?: Uint8Array,
    claims?: Record<string, unknown>,
  ): NativePermissionAdviceResult;
  requestDeletePermissionAdvice?(
    table: string,
    rowId: Uint8Array,
    author?: Uint8Array,
    claims?: Record<string, unknown>,
  ): NativePermissionAdviceResult;
  setTickScheduler(
    callback:
      | ((urgency: "immediate" | "deferred") => void)
      | ((error: Error | null, urgency: string) => void),
  ): void;
  /**
   * napi: every immediate tick the core has asked for so far, coalesced
   * requests included. Its scheduler callback runs on a later turn, so the
   * host compares this count around a call to know which requests it made.
   */
  tickRequests?(): number;
  onMutationError(callback: (event: MutationErrorEvent) => void): void;
  /**
   * A durable browser store's writes to its backing storage started failing
   * (`message`) or work again (`null`); only the browser WASM host has one.
   */
  onStorageFailure?(callback: (message: string | null) => void): void;
  /** A native host's upstream refused the credential; ticks keep running. */
  onAuthRejected?(callback: (reason: string) => void): void;
  /**
   * A native host's upstream connection failed for another reason, or
   * recovered (`null`); ticks keep running.
   */
  onUpstreamFailure?(
    callback: (failure: { reason: string; retrying: boolean; code?: string | null } | null) => void,
  ): void;
  setNonDurableClient?(): void;
  /** Exact wire features compiled into the native artifact backing this DB. */
  wireFeatures?(): number;
  setLargeValueStagingPolicy?(
    incomingBytesPerWindow: number,
    windowMs: number,
    maxAgeMs?: number | null,
  ): void;
  evictExpiredStagedLargeValues?(): number | Promise<number>;
  updateLargeValues?(
    table: string,
    rowId: Uint8Array,
    patch: Uint8Array,
    descriptors: unknown,
    updatedAtMs?: number | null,
  ): Write;
  updateLargeValuesInTransaction?(
    openTransactionId: string,
    table: string,
    rowId: Uint8Array,
    patch: Uint8Array,
    descriptors: unknown,
    updatedAtMs?: number | null,
  ): void;
  /** `updateLargeValues` with `{ head?, base?, updatedAtMs? }`: a branch view. */
  updateLargeValuesWithOptions?(
    table: string,
    rowId: Uint8Array,
    patch: Uint8Array,
    descriptors: unknown,
    options?: LargeValueUpdateOptions,
  ): Write;
  /** `updateLargeValuesInTransaction` with `{ head?, base?, updatedAtMs? }`. */
  updateLargeValuesInTransactionWithOptions?(
    openTransactionId: string,
    table: string,
    rowId: Uint8Array,
    patch: Uint8Array,
    descriptors: unknown,
    options?: LargeValueUpdateOptions,
  ): void;
  /**
   * `features`: the wire features the carrier negotiated, for a link with no
   * session context to pass (a server `Hello` without an authority).
   */
  connectUpstream(features?: number): Transport | Promise<Transport>;
  connectUpstreamWithSession?(
    protocolVersion: number,
    features: number,
    remoteNode: Uint8Array,
    remoteEpoch: bigint,
    localNode: Uint8Array,
    localEpoch: bigint,
  ): Transport | Promise<Transport>;
  acceptSubscriber?(
    author: Uint8Array,
    claims: Record<string, unknown>,
    localEpoch?: bigint,
  ): Transport | Promise<Transport>;
  acceptSubscriberWithSelfSignedProof?(
    claims: Record<string, unknown>,
    token: string,
    appId: string,
    claimedAuthor: string,
    localEpoch?: bigint,
    founding?: string,
  ): Transport | Promise<Transport>;
  tick(): void | Promise<void>;
  /** The slow-query report due now: one line per slow query shape. */
  takeSlowQueryReport?(app?: string): string[];
  /** Report query runs of at least `ms` milliseconds; 0 turns the log off. */
  setSlowQueryThresholdMs?(ms: number): void;
  /** Coalesce a subscription's undelivered deltas past `rows` changed rows. */
  setSubscriptionBacklogRows?(rows: number): void;
  close?(): void;
  free?(): void;
};

type NativeStreamingMutation = {
  push(chunk: Uint8Array): void | Promise<void>;
  finish(): Write | Promise<Write>;
  /** Stage the row mutation in the transaction the mutation began in. */
  finishInTransaction?(): void | Promise<void>;
  abort(): boolean | Promise<boolean>;
};

type NativePermissionAdviceRequest = {
  readonly promise: Promise<PermissionAdvice>;
  cancel(): void;
};

type NativePermissionAdviceResult =
  | NativePermissionAdviceRequest
  | string
  | PendingNativePermissionAdvice;

type Subscription = {
  readAll(): unknown[] | PendingNativeSubscriptionBatch;
  drain?(): unknown[] | PendingNativeSubscriptionBatch;
  /** Move this subscription into `pool`; returns the id its batches carry. */
  joinPool?(pool: SubscriptionPool): number;
  close?(): boolean;
};

/** One pooled subscription's events from a `SubscriptionPool.drain()`. */
type SubscriptionPoolBatch = {
  id: number;
  events: unknown[];
  /** The subscription failed after `events`; it has left the pool. */
  error?: { message: string; code: string } | null;
};

type SubscriptionPool = {
  drain(): SubscriptionPoolBatch[];
};

type Write = {
  readonly txId: string;
  readonly payload: Uint8Array;
  readonly rowId: Uint8Array;
  wait(tier: string, observeOnly?: boolean): Promise<void>;
  writeState(): unknown;
  /** How far its upload of large values has got; `null` without them. */
  progress?(): TransferProgress | null;
  close?(): boolean;
};

export type Transport = {
  close(): boolean;
  recvWireFrames(): unknown[];
  sendWireFrame(frame: Uint8Array): void;
  sendWireFrames?(frames: readonly Uint8Array[]): void;
  setOutboundScheduler?(callback: () => void): void;
  clearOutboundScheduler?(): void;
  routeAuxiliaryWireFrame?(frame: Uint8Array): unknown | Promise<unknown>;
  recvAuxiliaryWireFrames?(maxFrames?: number, maxBytes?: number): unknown[];
  auxiliaryReceiveTimeoutMs?(): number | null | undefined;
  expireAuxiliaryReceive?(): void;
  auxiliaryOutboundReady?(): boolean | Promise<void>;
  /** Bounded redacted diagnostics emitted by the auxiliary chunk relay. */
  takeAuxiliaryTrace?(): unknown[];
  setAuxiliaryTraceEnabled?(enabled: boolean): void;
  tick(): number | Promise<number>;
  /**
   * Why the core dropped this upstream link on its own (an `Error`-like
   * value with the core `code`, e.g. `authority_changed`), or `null` while
   * the link stands. Older bindings lack it.
   */
  upstreamRefusal?(): unknown;
  updateAuthenticatedClaims?(claims: Record<string, unknown>): void | Promise<void>;
  free?(): void;
};

type PendingTx = {
  id: OpenTransactionId;
  kind: TransactionKind;
  identity?: Uint8Array;
  requestSession?: RuntimeSession;
  /** External provenance fixed at begin, never supplied per staged operation. */
  attribution?: Uint8Array;
  hasStagedMutations: boolean;
};

type CompletedTx = {
  kind: TransactionKind;
  state: "committed" | "rolled_back";
};

type TransactionOwnerState = {
  pendingTxs: Map<string, PendingTx>;
  completedTxs: Map<string, CompletedTx>;
  writes: Map<string, Write>;
};

type ServerTransportErrorWaiter = {
  active: boolean;
  /** A write's Global wait outlives an outage the client keeps retrying (#3923). */
  throughOutage: boolean;
  reject: (error: Error) => void;
};

type ServerTransportWorkWaiter = {
  active: boolean;
  resolve: () => void;
};

type ServerConnectionAttempt = {
  /** The link machine's id for this attempt. */
  id: number;
  generation: number;
  carrier: WebSocketCarrier;
  terminal: Promise<Error>;
  resolveTerminal: (error: Error) => void;
  finished: boolean;
  outcome: Error | null;
  transport: Transport | null;
  retirement: Promise<void> | null;
  admission: Promise<Transport> | null;
  /** The attempt ended because its socket dropped, not on anything the server said. */
  socketDropped: boolean;
};

/**
 * The shared upstream link machine (`jazz::link` in the core). It decides when
 * the server WebSocket connects, how long it backs off, when an outage is
 * published and what a refused credential does; this adapter owns the socket
 * and the timer and steps the machine with one JSON document per input.
 */
type NativeUpstreamLink = { handle(nowMs: number, input: string): string };
type UpstreamLinkFailure =
  | {
      kind: "network" | "refused" | "serverNotReady" | "authRejected" | "fatal" | "reauthenticate";
      message: string;
    }
  /** A server's `WireError`, classified by the link. */
  | { kind: "wire"; code: string; retry: string; message: string; admitted: boolean };
type UpstreamLinkInput =
  | { type: "serverConfigured"; configured: boolean }
  | { type: "setOffline"; offline: boolean }
  | { type: "admitted"; attempt: number }
  | { type: "ended"; attempt: number; failure: UpstreamLinkFailure }
  | { type: "credentialUpdated" }
  | { type: "timerFired"; token: number };
type UpstreamLinkStatus = {
  phase:
    | "noServer"
    | "offline"
    | "connecting"
    | "live"
    | "backoff"
    | "awaitingCredential"
    | "stopped";
  reason: string | null;
  consecutiveFailures: number;
  outagePublished: boolean;
  /** Only a new server or `connect()` revives the link: a stop, or a refused credential no renewal fixes. */
  terminal: boolean;
};
type RuntimeSyncStatus = { link: LinkStatus; uploads: UploadStatus };
type UpstreamLinkStep = {
  actions: Array<
    | { type: "connect"; attempt: number }
    | { type: "close"; attempt: number }
    | { type: "armTimer"; token: number; afterMs: number }
    | { type: "cancelTimer"; token: number }
  >;
  events: Array<
    | { type: "status" }
    | { type: "authFailed"; reason: string; message: string }
    | { type: "authRestored" }
  >;
  status: UpstreamLinkStatus;
};

/**
 * How a server connection that ended with `error` is reported to the link.
 * The carrier's own socket drops are a network outage; anything the server
 * said goes to the link as it arrived, which classifies it in Rust
 * (`LinkFailure::from_wire_error`) as it does for every host.
 */
function upstreamLinkFailure(error: WireError, admitted: boolean): UpstreamLinkFailure {
  // The network or the server dropped the socket. A local-first client must
  // survive an outage of any length, including one it was opened in.
  if (isSocketDropWireError(error)) return { kind: "network", message: error.message };
  // This client could not read what the server sent: a local protocol
  // failure, not something the server said, so it stops as it always did.
  if (isLocalProtocolWireError(error)) return { kind: "fatal", message: error.message };
  return { kind: "wire", ...error, admitted };
}

function joinServerTransportRetirements(
  previous: Promise<void> | null,
  next: Promise<void>,
): Promise<void> {
  if (!previous) return next;
  return Promise.allSettled([previous, next]).then((results) => {
    for (const result of results) {
      if (result.status === "rejected") throw result.reason;
    }
  });
}

type AuxiliaryRelayTrace = {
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

type RuntimeSession = {
  account_id?: string;
  issuer: string;
  user_id: string;
  authMode?: string;
  claims: Record<string, unknown>;
  identity: Uint8Array;
  /** Module-owned marker selecting backend authority, never a public subject. */
  backendAuthority: boolean;
};

type PendingNativeOperation<T> = {
  poll(): T | null | undefined;
  cancel(): void;
  setWake(callback: () => void): void;
};

function isPendingNativeOperation<T>(value: unknown): value is PendingNativeOperation<T> {
  const candidate = value as Partial<PendingNativeOperation<T>> | null;
  return (
    typeof candidate?.poll === "function" &&
    typeof candidate.cancel === "function" &&
    typeof candidate.setWake === "function"
  );
}

type SubscriptionState = {
  openingAbort?: AbortController;
  /** Set once the subscription's native stream joined the runtime's pool. */
  poolId?: number;
  terminalError?: Error;
  terminalErrorDelivered?: boolean;
  source?: SubscriptionSource;
  reading: boolean;
  outputColumns: SubscriptionOutputColumns | null;
  tier: string;
  callback?: (result: RuntimeSubscriptionDelta | Error) => void;
  cancelled: boolean;
  /** The spaces this subscription uses (an app on encrypted tables). */
  spaces?: SubscriptionSpaceUse;
};

export type SubscriptionOutputColumns = {
  rootTable: string;
  rootColumns: readonly ColumnDescriptor[];
};

type SubscriptionSourceRead =
  | { type: "batch"; events: unknown[] }
  | { type: "pending"; retryAfterMs: number }
  | { type: "closed" };

type SubscriptionSource = {
  /** Native pull sources can join a pool and be read in one drain. */
  joinPool?(pool: SubscriptionPool): number;
  pull(
    ready: (read: SubscriptionSourceRead) => void,
    failed: (error: unknown) => void,
  ): SubscriptionSourceRead | undefined;
  close(): void;
};

export type RowState = {
  table: string;
  id: string;
  values: Value[];
  valuesByColumn?: Map<string, Value>;
};

type NativeRowFieldPlan = {
  name: string;
  index: number;
  type?: ColumnType;
  storageType: ValueType;
  includeInValues: boolean;
};

const textDecoder = new Utf8Decoder({ fatal: true });
const nativeRowFieldPlanCache = new WeakMap<WasmSchema, Map<string, NativeRowFieldPlan[]>>();

/**
 * Open a persistent native store. A store written in a storage format this
 * build does not read is refused by the binding with code
 * `unsupported_storage_codecs`; it is rethrown as an
 * `UnsupportedStorageCodecsError` so callers can match the class as well as
 * the code.
 */
function openPersistentDb(
  Runtime: NativeDbConstructor,
  dataPath: string,
  schema: Uint8Array,
  config: Uint8Array,
  selfSignedClientProof?: NativeSelfSignedClientProof,
  backendMode = false,
): NativeDb {
  try {
    return openPersistentNativeDb(
      Runtime,
      dataPath,
      schema,
      config,
      selfSignedClientProof,
      backendMode,
    );
  } catch (error) {
    throw asUnsupportedStorageCodecsError(error);
  }
}

function openPersistentNativeDb(
  Runtime: NativeDbConstructor,
  dataPath: string,
  schema: Uint8Array,
  config: Uint8Array,
  selfSignedClientProof: NativeSelfSignedClientProof | undefined,
  backendMode: boolean,
): NativeDb {
  if (selfSignedClientProof && backendMode) {
    throw new Error("A native runtime cannot be both self-signed and backend-scoped");
  }
  if (backendMode) {
    if (!Runtime.openPersistentAsBackend) {
      throw new Error(
        "Native runtime does not support explicit backend opens; rebuild the matching Jazz native artifact",
      );
    }
    return Runtime.openPersistentAsBackend(dataPath, schema, config);
  }
  if (selfSignedClientProof) {
    if (!Runtime.openPersistentWithSelfSignedProof) {
      throw new Error(
        "Native runtime does not support self-signed client opens; rebuild the matching Jazz native artifact",
      );
    }
    return Runtime.openPersistentWithSelfSignedProof(
      dataPath,
      schema,
      config,
      selfSignedClientProof.token,
      selfSignedClientProof.appId,
      selfSignedClientProof.claimedAuthor,
      // Only when stated: an older artifact takes no trailing founding.
      ...proofArguments(selfSignedClientProof),
    );
  }
  if (!Runtime.openPersistent) {
    throw new Error("Native runtime does not expose persistent storage");
  }
  return Runtime.openPersistent(dataPath, schema, config);
}

function openMemoryDb(
  Runtime: NativeDbConstructor,
  schema: Uint8Array,
  config: Uint8Array,
  selfSignedClientProof?: NativeSelfSignedClientProof,
  backendMode = false,
): NativeDb {
  if (selfSignedClientProof && backendMode) {
    throw new Error("A native runtime cannot be both self-signed and backend-scoped");
  }
  if (backendMode) {
    if (!Runtime.openMemoryAsBackend) {
      throw new Error(
        "Native runtime does not support explicit backend opens; rebuild the matching Jazz native artifact",
      );
    }
    return Runtime.openMemoryAsBackend(schema, config);
  }
  if (!selfSignedClientProof) return Runtime.openMemory(schema, config);
  if (!Runtime.openMemoryWithSelfSignedProof) {
    throw new Error(
      "Native runtime does not support self-signed client opens; rebuild the matching Jazz native artifact",
    );
  }
  return Runtime.openMemoryWithSelfSignedProof(
    schema,
    config,
    selfSignedClientProof.token,
    selfSignedClientProof.appId,
    selfSignedClientProof.claimedAuthor,
    ...proofArguments(selfSignedClientProof),
  );
}

/**
 * The trailing `founding` and `publishedKey` a self-signed open takes, when
 * the proof states them.
 */
function proofArguments(
  proof: NativeSelfSignedClientProof,
): [founding?: string, publishedKey?: Uint8Array] {
  if (proof.publishedKey !== undefined) return [proof.founding, proof.publishedKey];
  return foundingArgument(proof);
}

/** The trailing `founding` a self-signed admission takes, when the proof states one. */
function foundingArgument(proof: NativeSelfSignedClientProof): [] | [string] {
  return proof.founding === undefined ? [] : [proof.founding];
}

/**
 * The slow-query log: queries whose runs take at least `thresholdMs`
 * (default 50; 0 turns the log off) are reported with `console.warn`, one
 * line per query shape, naming `appId`.
 */
export type SlowQueryLogOptions = {
  appId?: string;
  thresholdMs?: number;
  /**
   * What `console.warn` shows. `"full"` (the default, for servers' logs): the
   * whole report line, with the query plan and SQL. `"summary"` (browsers,
   * whose console end users see): the line without its plan and SQL, which
   * go to `console.debug` (DevTools' "Verbose" level) instead.
   */
  consoleDetail?: "full" | "summary";
};

/** @internal Split a slow-query report line into its summary and its plan and SQL. */
function slowQuerySummary(line: string): string {
  // `SlowQuery::line` ends every line with ". Plan: <plan>. SQL: <sql>".
  const plan = line.indexOf(". Plan: ");
  return plan === -1 ? line : line.slice(0, plan);
}

/**
 * Where a {@link NativeRuntimeAdapter} is in its life. It only moves forward:
 *
 * - `open`: it admits work.
 * - `quiesced`: a foreground lease handoff closed mutation admission to read
 *   the final HLC high-water (`quiesceForegroundTxTimeHighWater`).
 * - `storageCleared`: its native store was deleted (`clearClientStorage`).
 * - `closing`: `close()` is tearing it down.
 * - `closed`: torn down, by `close()` or `discard()`.
 *
 * `quiesced` and `storageCleared` admit nothing, but leave the teardown to
 * `close()`: neither reaches `closed` on its own.
 */
export type NativeRuntimePhase = "open" | "quiesced" | "storageCleared" | "closing" | "closed";

const NATIVE_RUNTIME_PHASE_ORDER: Record<NativeRuntimePhase, number> = {
  open: 0,
  quiesced: 1,
  storageCleared: 1,
  closing: 2,
  closed: 3,
};

/** The callers' waits for one write (see `claimedWaits`). */
interface ClaimedWaits {
  /** Waits that have not ended. */
  open: number;
  /** Waits, ended ones included, whose tier the write has not reached. */
  unsettled: number;
  /** Whether one of them ended with the write's rejection. */
  reported: boolean;
  /** The rejection's event, until the open waits show whether one reports it. */
  missed: MutationErrorEvent | null;
}

export class NativeRuntimeAdapter implements Runtime {
  private readonly auxiliaryReceiveDeadlines = new Map<Transport, AuxiliaryReceiveDeadline>();
  private readonly pendingNativeAdmissionCancels = new Set<() => void>();
  private readonly pendingNativeReadCancels = new Set<() => void>();
  /** Pending native reads parked until the core can have made progress. */
  private readonly pendingReadWakes = new Set<() => void>();
  /** The native core asked for a tick that hasn't run yet: the tick after
   * it may have answered a pending read. */
  private nativeWorkSinceTick = false;
  /** A pending read is being polled: the ticks it asks for are its own. */
  private pollingRead = false;
  /** With a binding that counts its tick requests (`NativeDb.tickRequests`,
   * napi), the count the last scheduler callback accounted for... */
  private tickRequestsSeen = 0;
  /** ...and how many requests since then pending reads' polls made. napi
   * delivers a poll's request on a later turn, after `pollingRead` is reset:
   * the callback that covers it is news only for the requests beyond these. */
  private readTickRequests = 0;
  private readonly db: NativeDb;
  private readonly schemaBytes: Uint8Array;
  private readonly configBytes: Uint8Array;
  private readonly peerIdentity: Uint8Array;
  /** The principal of the first admitted credential naming one; see `assertCredentialKeepsPrincipal`. */
  private upstreamPrincipal: Uint8Array | null = null;
  private readonly selfSignedClientProof: NativeSelfSignedClientProof | undefined;
  private readonly scopeIsolatedRelay: boolean;
  private readonly schemaHash: string;
  private readonly trustedBackend: boolean;
  private readonly transactionOwner: TransactionOwnerState;
  private readonly pendingTxs: Map<string, PendingTx>;
  private readonly completedTxs: Map<string, CompletedTx>;
  private readonly writes: Map<string, Write>;
  private readonly pendingLocalSettlements = new Set<Promise<void>>();
  private readonly localSettlementListeners = new Set<(pending: boolean) => void>();
  // A streaming mutation can wait on its source while owning a native upload
  // handle. A foreground lease cannot return until every admitted handle has
  // published its write (and advanced the HLC) or has been aborted. Local
  // settlement starts only after a write has already been minted.
  private readonly pendingStreamingMutations = new Set<Promise<void>>();
  // Streaming sources can be consumed concurrently, but native `finish()`
  // mutates the owner runtime. WASM evaluates that runtime behind one async
  // borrow, so overlapping finalization can deadlock. Keep only this atomic
  // publication boundary FIFO; ordinary writes and source reads stay parallel.
  private streamingFinalization: Promise<void> = Promise.resolve();
  private readonly ownerRuntime: NativeRuntimeAdapter;
  /** The app named in slow-query reports (owner runtime only). */
  private slowQueryApp: string | undefined;
  private slowQueryConsoleDetail: SlowQueryLogOptions["consoleDetail"];
  get preparationOwner(): object {
    return this.ownerRuntime;
  }

  private readonly readAuthorizationHost: ReadAuthorizationHost;
  private readonly subscriptions = new Map<number, SubscriptionState>();
  /** Pooled native subscriptions, by pool id: one native call reads them all. */
  private subscriptionPool: SubscriptionPool | null | undefined;
  private readonly pooledSubscriptions = new Map<number, number>();
  private drainingSubscriptionPool = false;
  private subscriptionPoolDirty = false;
  private authFailureCallback: ((reason: string, message?: string) => void) | null = null;
  private authRestoredCallback: (() => void) | null = null;
  private mutationErrorCallback: ((event: MutationErrorEvent) => void) | null = null;
  /** Whether {@link mutationErrorCallback} takes handled rejections too. */
  private mutationErrorsIncludeHandled = false;
  private serverTransportErrorCallback:
    | ((error: Error, state: { retrying: boolean }) => void)
    | null = null;
  private readonly deliveredMutationErrors = new Set<string>();
  /**
   * The writes a caller waited for that have no outcome yet. The binding
   * counts a rejection as handled from the moment a wait starts, so this
   * tells a wait that reported it from one that ended first.
   */
  private readonly claimedWaits = new Map<string, ClaimedWaits>();
  private serverTransport: Transport | null = null;
  private peerUpstreamAttached = false;
  private nonDurableClient = false;
  private serverCarrier: WebSocketCarrier | null = null;
  private readonly webSocket: WebSocketConstructor | undefined;
  private serverCarrierPromise: Promise<WebSocketCarrier> | null = null;
  private serverConnectionAttempt: ServerConnectionAttempt | null = null;
  private serverReplacementRetirement: Promise<void> | null = null;
  private serverTransportError: Error | null = null;
  private serverTransportErrorWaiters: ServerTransportErrorWaiter[] = [];
  /**
   * Why the durable worker cannot write its store now (storage full, most
   * often), as relayed to this non-durable client. While set, its writes'
   * `local` waits reject: the worker holds them only in memory.
   */
  private localStorageFailure: Error | null = null;
  private readonly localStorageFailureWaiters = new Set<(error: Error) => void>();
  private serverTransportWorkEpoch = 0;
  private serverTransportWorkWaiters: ServerTransportWorkWaiter[] = [];
  private serverEndpointUrl: string | null = null;
  private serverAuthJson: string | null = null;
  private link: NativeUpstreamLink | null = null;
  private linkStatus: UpstreamLinkStatus | null = null;
  private readonly linkInputs: UpstreamLinkInput[] = [];
  private linkStepping = false;
  /** The attempt the link machine is waiting to hear from. */
  private linkAttemptId: number | null = null;
  private linkTimer: { token: number; handle: ReturnType<typeof setTimeout> } | null = null;
  /** Settles `serverCarrierPromise` while the link is not live. */
  private linkConnection: {
    resolve: (carrier: WebSocketCarrier) => void;
    reject: (error: Error) => void;
  } | null = null;
  /** The error that ended the attempt the machine is deciding about. */
  private linkFailure: Error | null = null;
  /**
   * Why the core dropped the last admitted link on its own (see
   * `Transport.upstreamRefusal`): the link is stopped with it until the next
   * attempt, which an explicit reconnect starts.
   */
  private upstreamRefusal: Error | null = null;
  private linkCloseReason = "server transport replaced";
  /** The client keeps reconnecting through the current `serverTransportError`. */
  private serverTransportErrorRetrying = false;
  private serverTransportErrorAwaitsAuth = false;
  private nativeAuthRefusalRenewable = false;
  /** A native host reported a refusal whose admission it has not shown since. */
  private nativeAuthRefused = false;
  private nativeLinkEverConnected = false;
  private nativeLinkPoll: ReturnType<typeof setInterval> | null = null;
  private firstLoadWaitSeen = false;
  private readonly remoteLink = new RemoteLinkStatePublisher(() => this.readRemoteLinkState());
  /**
   * What the core Db was last told by {@link reportBackendConnecting}; `null`
   * once that no longer holds, so the next report tells it again.
   */
  private reportedConnecting: boolean | null = false;
  private readonly linkStatusPublisher = new DerivedStatePublisher<LinkStatus>(
    () => this.upstreamLinkStatus(),
    sameLinkStatus,
  );
  private readonly syncStatusPublisher = new DerivedStatePublisher<RuntimeSyncStatus>(
    () => this.readSyncStatus(),
    (a, b) => sameUploadStatus(a.uploads, b.uploads) && sameLinkStatus(a.link, b.link),
  );
  /** The latest link failure, and the failing state it was recorded for. */
  private lastFailure: LinkFailure | null = null;
  private failingAs: string | null = null;
  private readonly pendingInboundServerFrames: Uint8Array[] = [];
  private serverInboundRouting: Promise<void> = Promise.resolve();
  private serverInboundProcessed = false;
  private readonly peerTransportWorkListeners = new Set<
    (requiresDistinctPass?: boolean, passCompleted?: boolean) => void
  >();
  private readonly auxiliaryTraceListeners = new Set<(entries: AuxiliaryRelayTrace[]) => void>();
  private readonly queryCoverageTraceListeners = new Set<
    (entry: {
      stage: "attach" | "covered";
      peerActivityEpoch: number;
      peerProcessedActivityEpoch: number;
    }) => void
  >();
  private peerTransportActivityEpoch = 0;
  private peerTransportProcessedActivityEpoch = 0;
  private coreTickScheduled = false;
  private coreDeadlineTimer: ReturnType<typeof setTimeout> | undefined;
  private coreDeadlineAt: number | undefined;
  private coreTickAgain = false;
  private coreOperation: {
    kind: "tick" | "admission";
    completion: Promise<void>;
  } | null = null;
  private readonly pendingTransportRetirements = new Map<
    Transport,
    Array<{ resolve: () => void; reject: (error: unknown) => void }>
  >();
  private serverPumpScheduled = false;
  private serverPumpRunning = false;
  private serverPumpAgain = false;
  private serverConnectionGeneration = 0;
  /** See {@link NativeRuntimePhase}. Only {@link advancePhase} moves it. */
  private phase: NativeRuntimePhase = "open";
  // A concurrent ordinary close must not dispose native state between a lease
  // handoff's mutation drain and its HLC readout.
  private foregroundLeaseCapture: Promise<bigint> | null = null;
  // While that drain runs, already-started native futures may hold the node
  // lock until a core tick completes their host continuation (cold storage,
  // admission deadlines). Mutation admission stays closed, but core progress
  // must continue, or the HLC readout waits behind them forever.
  private foregroundLeaseDraining = false;
  private nextSubscriptionId = 1;
  /** The installed encryption runtime's side, on the runtime that owns the database. */
  private encryptionState?: {
    native: NativeEncryptionDb;
    createHandle: EncryptionHandleFactory;
    serving: Pick<ReturnType<typeof servePrivateStore>, "stop" | "onStateChange">;
    uses: SpaceUse;
    handle?: Encryption;
    online?: boolean;
  };
  /**
   * The server link of the shared worker this tab follows, as the worker's
   * link fates relay it, and the worker connection that relayed it. A tab
   * behind a worker has no link of its own: without this its encryption
   * would take the tab's own `local-only` status for the server's.
   */
  private workerLink: { from: object; link: LinkStatus } | null = null;
  /** The worker connection made last: the one this tab follows now. */
  private latestWorker: object | null = null;

  static fromDb(
    db: NativeDb,
    schema: WasmSchema,
    node: Uint8Array,
    author: Uint8Array,
    sourceId: number,
    historyComplete: boolean,
    opts?: Pick<
      NonNullable<ConstructorParameters<typeof NativeRuntimeAdapter>[6]>,
      "selfSignedClientProof" | "scopeIsolatedRelay" | "slowQueryLog" | "subscriptionBacklogRows"
    >,
  ): NativeRuntimeAdapter {
    return new NativeRuntimeAdapter(null, schema, node, author, sourceId, historyComplete, {
      db,
      selfSignedClientProof: opts?.selfSignedClientProof,
      scopeIsolatedRelay: opts?.scopeIsolatedRelay,
      slowQueryLog: opts?.slowQueryLog,
      subscriptionBacklogRows: opts?.subscriptionBacklogRows,
    });
  }

  private serveEncryption(options: NativeEncryptionOptions): void {
    const native = this.db as unknown as NativeEncryptionDb;
    const serving = servePrivateStore(options.runtime, options.store);
    try {
      this.bindEncryption(native, serving, options.createHandle);
      // Verify the account in the background; the app may await `ready()` too.
      this.encryptionHandle()?.start();
    } catch (error) {
      serving.stop();
      throw error;
    }
  }

  /** The authority's catalogue identity for this table. */
  tableIdentity(table: string): string {
    if (!this.db.tableIdentity) throw new Error("This runtime does not support table identity.");
    return this.db.tableIdentity(table);
  }

  /** Adopt the private store bridge of the React Native foreground. */
  attachEncryption(
    native: NativeEncryptionDb,
    serving: Pick<ReturnType<typeof servePrivateStore>, "stop" | "onStateChange">,
    createHandle: EncryptionHandleFactory,
  ): void {
    this.bindEncryption(native, serving, createHandle);
    this.signalEncryptionOnline();
    // A native host's link is only seen by asking: watch it for as long as
    // encryption runs, so the runtime's own passes see it come up.
    this.startNativeLinkPoll();
  }

  private bindEncryption(
    native: NativeEncryptionDb,
    serving: Pick<ReturnType<typeof servePrivateStore>, "stop" | "onStateChange">,
    createHandle: EncryptionHandleFactory,
  ): void {
    this.encryptionState = { native, createHandle, serving, uses: new SpaceUse(native) };
  }

  /**
   * Runs a write, and again once the space's key is ready if it failed
   * `key-pending`. Closing the database, or this schema view, ends the
   * wait for the key (`EncryptionError` `closed`); the key's preparation
   * goes on.
   */
  retryAfterKey<T>(operation: () => T): T | Promise<T> {
    const owner = this.ownerRuntime;
    const state = owner.encryptionState;
    if (!state) return operation();
    return retryAfterKey(operation, async (space, startedAt, repeated) => {
      owner.signalEncryptionOnline();
      const asked = state.native.encryptionCall("retryWrite", { ...space, startedAt, repeated });
      // A view's own close ends its writes' waits; the owner's ends all.
      const waiting = owner.untilClosed(asked);
      return JSON.parse(await (this === owner ? waiting : this.untilClosed(waiting)));
    });
  }

  /** Ends each write's wait for a key, as this runtime (or view) closes. */
  private readonly keyWaits = new Set<(error: EncryptionError) => void>();

  /** `waiting`, unless this runtime closes first: then `closed`. */
  private async untilClosed<T>(waiting: Promise<T>): Promise<T> {
    if (this.phase === "closing" || this.phase === "closed") throw keyWaitClosed();
    let leave!: (error: EncryptionError) => void;
    const closed = new Promise<never>((_, reject) => {
      leave = reject;
    });
    this.keyWaits.add(leave);
    try {
      return await Promise.race([waiting, closed]);
    } finally {
      this.keyWaits.delete(leave);
    }
  }

  private endKeyWaits(): void {
    for (const leave of this.keyWaits) leave(keyWaitClosed());
    this.keyWaits.clear();
  }

  /**
   * The encryption handle of this database, when the app declares encryption
   * and opened with its runtime (`undefined` otherwise).
   */
  encryptionHandle(): Encryption | undefined {
    const state = this.ownerRuntime.encryptionState;
    if (!state) return undefined;
    if (!state.handle) {
      const owner = this.ownerRuntime;
      const native = state.native;
      // On a native host each call first tells the runtime the link as it
      // is now: that link is seen only by asking, and a call made just
      // after it came up would otherwise find the runtime offline. Other
      // hosts tell the runtime of each change of their link as it happens.
      state.handle = state.createHandle(
        owner.db?.nativeConnectionStatus
          ? {
              encryptionCall: (op, args) => {
                owner.signalEncryptionOnline();
                return native.encryptionCall(op, args);
              },
              takeEncryptionReports: () => native.takeEncryptionReports(),
              encryptionState: () => native.encryptionState(),
            }
          : native,
        state.serving.onStateChange,
      );
      if (this.ownerRuntime.closed) state.handle.stop();
      // A refusal that came before the handle did still ends its ready().
      const refusal = this.ownerRuntime.authRefusal;
      if (refusal !== undefined) state.handle.authRefused(refusal);
    }
    return state.handle;
  }

  /** Why the server refuses this runtime's credential for good, until it accepts one. */
  private authRefusal: string | undefined;

  /**
   * @internal The server refused this runtime's credential for good: its
   * encryption handle's `ready()` fails at once with `message`, now or once
   * the handle exists, until {@link noteAuthRestored}.
   */
  noteAuthRefused(message: string): void {
    if (this !== this.ownerRuntime) return this.ownerRuntime.noteAuthRefused(message);
    this.authRefusal = message;
    this.encryptionState?.handle?.authRefused(message);
  }

  /** @internal The server accepts this runtime's credential again. */
  noteAuthRestored(): void {
    if (this !== this.ownerRuntime) return this.ownerRuntime.noteAuthRestored();
    this.authRefusal = undefined;
    this.encryptionState?.handle?.authRestored();
  }

  /** The migrations this runtime's app ships (see {@link ClientMigrations}). */
  readonly migrations: ClientMigrations | undefined;

  /**
   * Admit another build of the app (`schema`, shipping `migrations`) into
   * this open store beside its current schema, when the two differ only in
   * indexes: the store builds that build's indexes, and sessions of its
   * version are served. Throws, admitting nothing, when the store refuses
   * it (they differ in more, the lens to its version isn't empty, or this
   * runtime can't).
   */
  admitSiblingBuild(schema: WasmSchema, migrations?: ClientMigrations): void {
    if (!this.db.admitSiblingBuild) {
      throw new Error("This Jazz runtime can't admit another build into an open store");
    }
    this.db.admitSiblingBuild(
      encodeSchema(schema),
      migrations ? clientMigrationsBytes(migrations) : undefined,
    );
  }

  /** A view of `schema`, whose app ships `migrations` (see {@link ClientMigrations}). */
  registerSchemaView(schema: WasmSchema, migrations?: ClientMigrations): NativeRuntimeAdapter {
    return new NativeRuntimeAdapter(null, schema, this.node, this.peerIdentity, 1, true, {
      db: this.db.registerSchema(
        encodeSchema(schema),
        migrations ? clientMigrationsBytes(migrations) : undefined,
      ),
      // Registered schema views are façades over this same native open. The
      // capability is private to the owner and must survive view creation so
      // backend reads keep selecting the backend ABI rather than identity ABI.
      backendMode: this.trustedBackend,
      owner: this,
    });
  }

  constructor(
    Runtime: NativeDbConstructor | null,
    private readonly schema: WasmSchema,
    private readonly node: Uint8Array,
    author: Uint8Array,
    // Retained for constructor compatibility; production row IDs must use the core clock source.
    _sourceId: number,
    historyComplete: boolean,
    opts?: {
      persistentPath?: string;
      db?: NativeDb;
      initialSyncFlushEvery?: number;
      selfSignedClientProof?: NativeSelfSignedClientProof;
      scopeIsolatedRelay?: boolean;
      readAuthorizationHost?: ReadAuthorizationHost;
      backendMode?: boolean;
      /** The node a backend's SYSTEM provenance names, when not `node`. */
      systemNode?: Uint8Array;
      owner?: NativeRuntimeAdapter;
      /** Where slow queries are reported (`console.warn`): see {@link SlowQueryLogOptions}. */
      slowQueryLog?: SlowQueryLogOptions;
      /** See {@link DbConfig.subscriptionBacklogRows}. */
      subscriptionBacklogRows?: number;
      /** How this runtime opens its server socket, when not the platform's own WebSocket. */
      webSocket?: WebSocketConstructor;
      /** The app's versions and migrations: see {@link ClientMigrations}. */
      migrations?: ClientMigrations;
      /** An app that declares encryption opens with its runtime installed. */
      encryption?: NativeEncryptionOptions;
      /**
       * A backend of an app that declares encryption holds no keys: it opens
       * with hooks that relay ciphertext and refuse encrypted columns.
       */
      keyless?: { bindings: string; appId: string; environment: string };
      /** Where the app's declarations make a column plaintext to its code (see {@link plainSchema}). */
      plainEntries?: PlainEntries;
    },
  ) {
    // The app's code sees encrypted columns as their plaintext types; what
    // goes to the database (`schemaBytes`, the hash) stays as stored.
    // A keyless backend's reads carry no encrypted column: optional there.
    (this as unknown as { schema: WasmSchema }).schema = plainSchema(schema, opts?.plainEntries, {
      keyless: opts?.keyless !== undefined,
    });
    this.ownerRuntime = opts?.owner?.ownerRuntime ?? this;
    this.readAuthorizationHost =
      opts?.owner?.readAuthorizationHost ?? opts?.readAuthorizationHost ?? "client-local";
    this.transactionOwner = opts?.owner?.transactionOwner ?? {
      pendingTxs: new Map(),
      completedTxs: new Map(),
      writes: new Map(),
    };
    this.pendingTxs = this.transactionOwner.pendingTxs;
    this.completedTxs = this.transactionOwner.completedTxs;
    this.writes = this.transactionOwner.writes;
    this.schemaBytes = encodeSchema(schema);
    this.trustedBackend = (opts?.owner?.trustedBackend ?? opts?.backendMode) === true;
    this.selfSignedClientProof = opts?.selfSignedClientProof;
    this.scopeIsolatedRelay = opts?.scopeIsolatedRelay === true;
    this.webSocket = opts?.webSocket;
    this.configBytes = openConfig(
      node,
      author,
      undefined,
      historyComplete,
      opts?.initialSyncFlushEvery,
      opts?.selfSignedClientProof,
      opts?.migrations,
      opts?.systemNode,
    );
    this.peerIdentity = author;
    this.migrations = opts?.owner?.migrations ?? opts?.migrations;
    this.schemaHash = serializeRuntimeSchema(schema);
    if (opts?.db) {
      this.db = opts.db;
    } else if (opts?.keyless) {
      if (!Runtime) throw new Error("Native runtime constructor required for an encrypted app");
      const { bindings, appId, environment } = opts.keyless;
      if (!opts.backendMode) {
        // A session's client (one a backend serves a thin session's
        // transactions with) holds no keys either, but writes as the
        // session, never as SYSTEM.
        if (opts.persistentPath) {
          throw new Error(
            "A keyless store of an encrypted app opens in memory unless it is the backend's own",
          );
        }
        if (!Runtime.openMemoryKeyless) {
          throw new Error(
            "Native runtime does not support encrypted apps; rebuild the Jazz native artifact",
          );
        }
        this.db = Runtime.openMemoryKeyless(
          this.schemaBytes,
          this.configBytes,
          bindings,
          appId,
          environment,
          opts.selfSignedClientProof ?? null,
        );
      } else if (opts.persistentPath) {
        if (!Runtime.openPersistentAsBackendKeyless) {
          throw new Error(
            "Native runtime does not support encrypted apps; rebuild the Jazz native artifact",
          );
        }
        this.db = Runtime.openPersistentAsBackendKeyless(
          opts.persistentPath,
          this.schemaBytes,
          this.configBytes,
          bindings,
          appId,
          environment,
        );
      } else {
        if (!Runtime.openMemoryAsBackendKeyless) {
          throw new Error(
            "Native runtime does not support encrypted apps; rebuild the Jazz native artifact",
          );
        }
        this.db = Runtime.openMemoryAsBackendKeyless(
          this.schemaBytes,
          this.configBytes,
          bindings,
          appId,
          environment,
        );
      }
    } else if (opts?.encryption) {
      if (!Runtime) throw new Error("Native runtime constructor required for an encrypted app");
      if (opts.backendMode) {
        throw new Error(
          "End-to-end encryption is not supported on a backend client yet: a backend cannot hold a device's keys",
        );
      }
      const proof = opts.selfSignedClientProof
        ? {
            token: opts.selfSignedClientProof.token,
            claimedAuthor: opts.selfSignedClientProof.claimedAuthor,
            // The token's audience and the account's founding, where they
            // aren't the runtime's app id (its encryption domain).
            appId: opts.selfSignedClientProof.appId,
            ...(opts.selfSignedClientProof.founding !== undefined
              ? { founding: opts.selfSignedClientProof.founding }
              : {}),
            ...(opts.selfSignedClientProof.publishedKey !== undefined
              ? { publishedKey: opts.selfSignedClientProof.publishedKey }
              : {}),
          }
        : null;
      if (opts.persistentPath) {
        if (!Runtime.openPersistentEncrypted) {
          throw new Error(
            "Native runtime does not support encrypted apps; rebuild the Jazz native artifact",
          );
        }
        this.db = Runtime.openPersistentEncrypted(
          opts.persistentPath,
          this.schemaBytes,
          this.configBytes,
          opts.encryption.runtime,
          proof,
        );
      } else {
        if (!Runtime.openMemoryEncrypted) {
          throw new Error(
            "Native runtime does not support encrypted apps; rebuild the Jazz native artifact",
          );
        }
        this.db = Runtime.openMemoryEncrypted(
          this.schemaBytes,
          this.configBytes,
          opts.encryption.runtime,
          proof,
        );
      }
      this.serveEncryption(opts.encryption);
    } else if (opts?.persistentPath) {
      if (!Runtime) {
        throw new Error("Native runtime constructor required for persistent storage");
      }
      this.db = openPersistentDb(
        Runtime,
        opts.persistentPath,
        this.schemaBytes,
        this.configBytes,
        opts?.selfSignedClientProof,
        opts?.backendMode,
      );
    } else {
      if (!Runtime) {
        throw new Error("Native runtime constructor required for memory storage");
      }
      this.db = openMemoryDb(
        Runtime,
        this.schemaBytes,
        this.configBytes,
        opts?.selfSignedClientProof,
        opts?.backendMode,
      );
    }
    if (opts?.owner) return;
    this.slowQueryApp = opts?.slowQueryLog?.appId;
    this.slowQueryConsoleDetail = opts?.slowQueryLog?.consoleDetail;
    const threshold = opts?.slowQueryLog?.thresholdMs;
    if (threshold !== undefined) {
      if (!Number.isFinite(threshold) || threshold < 0) {
        throw new Error("slowQueryThresholdMs must be a non-negative number of milliseconds");
      }
      this.db.setSlowQueryThresholdMs?.(threshold);
    }
    const backlogRows = opts?.subscriptionBacklogRows;
    if (backlogRows !== undefined) {
      assertBacklogRows(backlogRows, "subscriptionBacklogRows");
      this.db.setSubscriptionBacklogRows?.(backlogRows);
    }
    if (typeof this.db.setTickScheduler !== "function") {
      throw new Error("Native runtime requires db.setTickScheduler");
    }
    this.db.setTickScheduler(((first: Error | string | null, second?: string) => {
      const urgency = typeof first === "string" ? first : second;
      this.ownerRuntime.noteTickRequest(urgency);
      if (
        urgency === "immediate" ||
        urgency === "deferred" ||
        urgency === "after-current-turn" ||
        (typeof urgency === "string" && urgency.startsWith("after:"))
      ) {
        this.scheduleCoreWake(urgency as CoreTickWake);
      }
    }) as (error: Error | null, urgency: string) => void);
    // A native host's socket reports a failed upstream connection as
    // connection state, as the web socket path does: the remote link is
    // unavailable and remote subscriptions fail once it stops retrying,
    // while local work keeps running (#4337).
    this.db.onUpstreamFailure?.((failure) => {
      this.noteNativeAuthRestored();
      if (!failure) {
        this.nativeAuthRefusalRenewable = false;
        return this.clearRemoteServerTransportError();
      }
      // A refusal keeps the core's code, as `Transport.upstreamRefusal` does
      // on napi and wasm: a changed authority is an AuthorityChangedError.
      const error = failure.code
        ? upstreamRefusalError({ code: failure.code, message: failure.reason })!
        : new Error(failure.reason);
      this.handleServerTransportError(
        error,
        this.serverConnectionGeneration,
        failure.retrying || this.nativeAuthRefusalRenewable,
      );
    });
  }

  createPeerAuthority(): { node: Uint8Array; epoch: bigint; features: number } {
    return {
      node: this.node,
      epoch: runtimeConnectionIncarnation(),
      features: this.nativeWireFeatures(),
    };
  }

  async connectUpstreamPeer(authority?: {
    node: Uint8Array;
    epoch: bigint;
    features: number;
  }): Promise<Transport> {
    if (this !== this.ownerRuntime) return await this.ownerRuntime.connectUpstreamPeer(authority);
    this.peerUpstreamAttached = true;
    if (authority)
      return this.connectNegotiatedUpstream({
        protocolVersion: WIRE_PROTOCOL_VERSION,
        features: authority.features,
        authority,
      });
    return await this.db.connectUpstream();
  }

  onPeerTransportWork(
    listener: (requiresDistinctPass?: boolean, passCompleted?: boolean) => void,
  ): () => void {
    if (this !== this.ownerRuntime) return this.ownerRuntime.onPeerTransportWork(listener);
    this.peerTransportWorkListeners.add(listener);
    return () => {
      this.peerTransportWorkListeners.delete(listener);
    };
  }

  /** Subscribe to bounded, redacted auxiliary-relay diagnostics. */
  onAuxiliaryTrace(listener: (entries: AuxiliaryRelayTrace[]) => void): () => void {
    if (this !== this.ownerRuntime) return this.ownerRuntime.onAuxiliaryTrace(listener);
    this.auxiliaryTraceListeners.add(listener);
    this.serverTransport?.setAuxiliaryTraceEnabled?.(true);
    return () => {
      this.auxiliaryTraceListeners.delete(listener);
      if (this.auxiliaryTraceListeners.size === 0) {
        this.serverTransport?.setAuxiliaryTraceEnabled?.(false);
      }
    };
  }

  /** @internal Redacted browser-worker lifecycle diagnostics. */
  onQueryCoverageTrace(
    listener: (entry: {
      stage: "attach" | "covered";
      peerActivityEpoch: number;
      peerProcessedActivityEpoch: number;
    }) => void,
  ): () => void {
    if (this !== this.ownerRuntime) return this.ownerRuntime.onQueryCoverageTrace(listener);
    this.queryCoverageTraceListeners.add(listener);
    return () => this.queryCoverageTraceListeners.delete(listener);
  }

  private emitQueryCoverageTrace(stage: "attach" | "covered"): void {
    if (this !== this.ownerRuntime) {
      this.ownerRuntime.emitQueryCoverageTrace(stage);
      return;
    }
    const entry = {
      stage,
      peerActivityEpoch: this.peerTransportActivityEpoch,
      peerProcessedActivityEpoch: this.peerTransportProcessedActivityEpoch,
    };
    for (const listener of this.queryCoverageTraceListeners) listener(entry);
  }

  notifyPeerTransportActivity(): void {
    if (this !== this.ownerRuntime) return this.ownerRuntime.notifyPeerTransportActivity();
    this.peerTransportActivityEpoch += 1;
    // External peer ingress can alter the result visible through every peer,
    // including one whose evaluator pass began before this frame arrived.
    // Require a distinct post-admission pass; routine end-of-pass work remains
    // coalescible and therefore cannot create a self-sustaining pump loop.
    this.notifyPeerTransportWork(true);
  }

  async progressPeerTransport(): Promise<void> {
    if (this !== this.ownerRuntime) return this.ownerRuntime.progressPeerTransport();
    const activityReadyForProcessing = this.peerTransportActivityEpoch;
    await this.runCoreTick();
    if (this.closed) return;
    this.peerTransportProcessedActivityEpoch = Math.max(
      this.peerTransportProcessedActivityEpoch,
      activityReadyForProcessing,
    );
  }

  retirePeerTransport(transport: Transport): Promise<void> {
    if (this !== this.ownerRuntime) return this.ownerRuntime.retirePeerTransport(transport);
    this.auxiliaryReceiveDeadlines.get(transport)?.close();
    this.auxiliaryReceiveDeadlines.delete(transport);
    if (!this.coreOperation) {
      transport.close();
      return Promise.resolve();
    }
    return new Promise<void>((resolve, reject) => {
      const waiters = this.pendingTransportRetirements.get(transport) ?? [];
      waiters.push({ resolve, reject });
      this.pendingTransportRetirements.set(transport, waiters);
    });
  }

  setNonDurableClient(): void {
    if (this !== this.ownerRuntime) return this.ownerRuntime.setNonDurableClient();
    if (!this.db.setNonDurableClient) {
      throw new Error("Native runtime does not expose non-durable client mode");
    }
    this.db.setNonDurableClient();
    this.nonDurableClient = true;
  }

  /** @internal Return the native HLC high-water for a foreground lease handoff. */
  foregroundTxTimeHighWater(): bigint | Promise<bigint> {
    if (this !== this.ownerRuntime) return this.ownerRuntime.foregroundTxTimeHighWater();
    if (!this.db.foregroundTxTimeHighWater) {
      throw new Error("Native runtime does not expose foreground transaction high-water");
    }
    return this.db.foregroundTxTimeHighWater();
  }

  /**
   * Close mutation admission, drain already-started native work, then return
   * the final HLC high-water. No synchronous or async write can mint after
   * this resolves. The ordinary `close()` call remains responsible for final
   * native disposal after the lease owner has durably recorded this value.
   * @internal
   */
  quiesceForegroundTxTimeHighWater(): Promise<bigint> {
    if (this !== this.ownerRuntime) {
      return this.ownerRuntime.quiesceForegroundTxTimeHighWater();
    }
    if (this.foregroundLeaseCapture) return this.foregroundLeaseCapture;
    if (this.closed) throw new Error(`Native runtime is already ${this.phase}`);
    this.advancePhase("quiesced");
    this.clearCoreDeadline();
    this.foregroundLeaseDraining = true;
    const capture = this.captureForegroundTxTimeHighWater().finally(() => {
      this.foregroundLeaseDraining = false;
      this.clearCoreDeadline();
    });
    this.foregroundLeaseCapture = capture;
    return capture;
  }

  /** Core ticks run while open, and while a lease handoff drains started work. */
  private coreProgressAllowed(): boolean {
    return !this.closed || this.foregroundLeaseDraining;
  }

  private async captureForegroundTxTimeHighWater(): Promise<bigint> {
    await Promise.all(this.pendingStreamingMutations);
    await Promise.all(this.pendingLocalSettlements);
    await this.coreOperation?.completion.catch(() => undefined);
    return await this.foregroundTxTimeHighWater();
  }

  /** @internal Seed a foreground lease high-water before the first local write. */
  seedForegroundTxTimeHighWater(highWater: bigint): void {
    if (this !== this.ownerRuntime) {
      return this.ownerRuntime.seedForegroundTxTimeHighWater(highWater);
    }
    if (!this.db.seedForegroundTxTimeHighWater) {
      throw new Error("Native runtime does not expose foreground transaction high-water seeding");
    }
    this.db.seedForegroundTxTimeHighWater(highWater);
  }

  /** Configure Jazz-owned upload rate and unpublished-tree expiry policy. */
  setLargeValueStagingPolicy(
    incomingBytesPerWindow: number,
    windowMs: number,
    maxAgeMs?: number | null,
  ): void {
    if (this !== this.ownerRuntime) {
      return this.ownerRuntime.setLargeValueStagingPolicy(
        incomingBytesPerWindow,
        windowMs,
        maxAgeMs,
      );
    }
    if (!this.db.setLargeValueStagingPolicy) {
      throw new Error("Native runtime does not expose large-value staging policy");
    }
    this.db.setLargeValueStagingPolicy(incomingBytesPerWindow, windowMs, maxAgeMs);
  }

  /** Run one idempotent expiry pass from an environment-owned timer. */
  async evictExpiredStagedLargeValues(): Promise<number> {
    if (this !== this.ownerRuntime) {
      return await this.ownerRuntime.evictExpiredStagedLargeValues();
    }
    if (!this.db.evictExpiredStagedLargeValues) {
      throw new Error("Native runtime does not expose large-value staging maintenance");
    }
    return await this.db.evictExpiredStagedLargeValues();
  }

  /**
   * Serve a peer (a tab) whose replica is `identity`. A store configured as
   * a user serves only its own identity: it uploads what its peers write as
   * itself, so a peer of another identity is refused (`identity_mismatch`).
   */
  async acceptPeer(
    claims: Record<string, unknown> = {},
    localEpoch?: bigint,
    identity: Uint8Array = this.peerIdentity,
  ): Promise<Transport> {
    if (this !== this.ownerRuntime)
      return this.ownerRuntime.acceptPeer(claims, localEpoch, identity);
    if (this.closed) throw runtimeClosedError("Native runtime is closed");
    return this.runWhenCoreIdle(async () => {
      if (this.closed) throw runtimeClosedError("Native runtime is closed");
      // Reserve ownership before entering the binding: replay can suspend on
      // storage while ticks, other admissions and transport retirement arrive.
      let release!: () => void;
      this.coreOperation = {
        kind: "admission",
        completion: new Promise<void>((resolve) => {
          release = resolve;
        }),
      };
      try {
        const proof = this.selfSignedClientProof;
        let subscriber: Transport;
        if (proof) {
          // The proof is this store's own: it vouches for no other identity.
          if (!sameBytes(identity, this.peerIdentity)) throw identityMismatchError();
          if (!this.db.acceptSubscriberWithSelfSignedProof) {
            throw new Error(
              "Native runtime does not support self-signed subscriber admission; rebuild the matching Jazz WASM artifact",
            );
          }
          subscriber = await this.db.acceptSubscriberWithSelfSignedProof(
            claims,
            proof.token,
            proof.appId,
            proof.claimedAuthor,
            localEpoch,
            ...foundingArgument(proof),
          );
        } else {
          if (!this.db.acceptSubscriber) {
            throw new Error("Native runtime does not expose subscriber links");
          }
          subscriber = await this.db.acceptSubscriber(identity, claims, localEpoch);
        }
        if (this.closed) {
          // We still own the slot. Awaiting gated retirement here would wait
          // on this admission itself; the native future has already unwound.
          subscriber.close();
          throw new Error("Native runtime closed during subscriber admission");
        }
        return subscriber;
      } finally {
        this.drainTransportRetirements();
        this.coreOperation = null;
        // This is an ownership barrier, not the admission result. A failed
        // page read must not poison queued work with its rejection.
        release();
        if (this.coreTickAgain && !this.closed) this.scheduleCoreTick();
      }
    });
  }

  private async runWhenCoreIdle<T>(operation: () => T | Promise<T>): Promise<T> {
    const owner = this.ownerRuntime;
    while (owner.coreOperation) {
      await owner.coreOperation.completion;
    }
    // Run in the same continuation as the final idle check. Returning an
    // "idle" promise first would let queued work acquire the node before the
    // caller's operation runs or reserves its own asynchronous admission.
    return operation();
  }

  /**
   * Forward the host's view of the server link to the core Db, which owns the
   * first-load wait of local-first reads. Hosts whose link lives in Rust derive it
   * there and expose no setter.
   */
  setRemoteLinkHint(state: RemoteLinkState): void {
    if (this !== this.ownerRuntime) return this.ownerRuntime.setRemoteLinkHint(state);
    if (this.closed) return;
    this.db.setRemoteLinkHint?.(REMOTE_LINK_HINTS[state]);
  }

  /** Live reachability of this runtime's upstream server. */
  remoteLinkState(): RemoteLinkState {
    if (this !== this.ownerRuntime) return this.ownerRuntime.remoteLinkState();
    return this.readRemoteLinkState();
  }

  /** Observe changes of {@link remoteLinkState}. */
  onRemoteLinkStateChange(listener: (state: RemoteLinkState) => void, signal: AbortSignal): void {
    if (this !== this.ownerRuntime) {
      this.ownerRuntime.onRemoteLinkStateChange(listener, signal);
      return;
    }
    this.remoteLink.subscribe(listener, signal);
    this.startNativeLinkPoll();
  }

  /**
   * A native host owns its socket and exposes status only by request; each
   * request also lets the relay report the link to the core read gate. Poll
   * only while someone listens, this runtime has issued a read that may
   * wait for the server (local first with `firstLoadRemoteWaitMs`), or
   * encryption runs, so apps that do none of these pay nothing.
   */
  private startNativeLinkPoll(): void {
    if (
      !this.db?.nativeConnectionStatus ||
      this.nativeLinkPoll ||
      this.closed ||
      !this.linkHasListeners()
    ) {
      return;
    }
    this.nativeLinkPoll = setInterval(() => {
      if (!this.linkHasListeners()) this.stopNativeLinkPoll();
      else this.linkChanged();
    }, NATIVE_LINK_POLL_MS);
  }

  private noteFirstLoadWait(optionsJson?: string | null): void {
    if (!readFirstLoadWaitsForRemote(optionsJson)) return;
    const owner = this.ownerRuntime;
    if (owner.firstLoadWaitSeen) return;
    owner.firstLoadWaitSeen = true;
    owner.startNativeLinkPoll();
  }

  private stopNativeLinkPoll(): void {
    if (this.nativeLinkPoll) clearInterval(this.nativeLinkPoll);
    this.nativeLinkPoll = null;
  }

  /**
   * Whether someone observes the link: a sync status listener, a read
   * gate listener once a read may wait for the server, or encryption,
   * which is told when the link goes away or comes back.
   */
  private linkHasListeners(): boolean {
    return (
      this.syncStatusPublisher.hasListeners ||
      this.linkStatusPublisher.hasListeners ||
      (this.firstLoadWaitSeen && this.remoteLink.hasListeners) ||
      (this.encryptionState !== undefined && !this.closed)
    );
  }

  /**
   * A backend's runtime has no connection manager to report its link
   * ({@link setRemoteLinkHint}), and its core Db learns of a link only once
   * it is up. Tell it while the link connects, so a read with
   * `firstLoadRemoteWaitMs` waits for the connection, and stops when the
   * attempt fails. No other read is affected.
   */
  private reportBackendConnecting(): void {
    if (!this.trustedBackend || this.closed) return;
    const connecting = this.readRemoteLinkState() === "connecting";
    if (connecting === this.reportedConnecting) return;
    this.reportedConnecting = connecting;
    this.db.setUpstreamConnecting?.(connecting);
  }

  private linkChanged(): void {
    if (this === this.ownerRuntime) {
      this.noteNativeAuthRestored();
      this.noteLinkFailure();
      this.reportBackendConnecting();
    }
    this.signalEncryptionOnline();
    this.remoteLink.changed();
    this.linkStatusPublisher.changed();
    this.syncStatusPublisher.changed();
  }

  /**
   * A connection `from` to the shared worker was made: it replaces the one
   * before it, which may still hold the link it last relayed.
   */
  noteWorkerConnection(from: object): void {
    if (this !== this.ownerRuntime) return this.ownerRuntime.noteWorkerConnection(from);
    this.latestWorker = from;
  }

  /**
   * The server link of the worker this tab follows, from a link fate the
   * worker connection `from` received. The tab's encryption is online
   * only while it is connected.
   */
  noteWorkerLink(from: object, link: LinkStatus): void {
    if (this !== this.ownerRuntime) return this.ownerRuntime.noteWorkerLink(from, link);
    this.workerLink = { from, link };
    this.signalEncryptionOnline();
  }

  /**
   * The worker connection `from` failed: until another relays the
   * worker's link, this tab cannot reach the server. That holds when it is
   * the connection that relayed the link, and when it is the one that
   * replaced it: the link relayed before belongs to a connection gone.
   */
  forgetWorkerLink(from: object): void {
    if (this !== this.ownerRuntime) return this.ownerRuntime.forgetWorkerLink(from);
    if (this.workerLink?.from !== from && this.latestWorker !== from) return;
    this.workerLink = { from, link: offlineLink("stopped") };
    this.signalEncryptionOnline();
  }

  /**
   * Tells the encryption runtime when the connection to the server goes away
   * or comes back: the worker's link in a tab that follows one, this
   * runtime's own otherwise.
   */
  private signalEncryptionOnline(): void {
    const state = this.ownerRuntime.encryptionState;
    if (!state || this !== this.ownerRuntime || this.closed) return;
    const link = this.workerLink?.link ?? this.upstreamLinkStatus();
    const online = link.state === "connected";
    if (state.online === online) return;
    state.online = online;
    try {
      state.native.encryptionSetOnline(online);
    } catch {
      // The database is closing.
    }
  }

  /** The upstream link as the app sees it; see {@link LinkStatus}. */
  upstreamLinkStatus(): LinkStatus {
    if (this !== this.ownerRuntime) return this.ownerRuntime.upstreamLinkStatus();
    if (this.closed) return offlineLink("stopped", false);
    const nativeStatus = this.db?.nativeConnectionStatus?.();
    if (nativeStatus) {
      if (!nativeStatus.configured) return LOCAL_ONLY;
      if (nativeStatus.explicitlyOffline) return offlineLink("disconnected");
      if (nativeStatus.authRejected) return offlineLink("auth");
      if (nativeStatus.connected) return CONNECTED;
      // The relay reports a failure only once its link machine published
      // an outage, or stopped.
      if (this.serverTransportError) {
        if (this.serverTransportErrorRetrying) return offlineLink("network");
        return isAuthorityChangedError(this.serverTransportError)
          ? offlineLink("authority-changed", false)
          : stoppedLink(this.serverTransportError.message);
      }
      return CONNECTING;
    }
    if (this.linkStatus?.phase === "stopped" && isAuthorityChangedError(this.upstreamRefusal)) {
      return offlineLink("authority-changed", false);
    }
    return linkStatusFromUpstream(this.linkStatus);
  }

  /**
   * Delete this runtime's local store, where its native host can (React
   * Native's relay): `deleteClientStorage()`. The runtime is closed with it;
   * the account stays, and the next client opens a fresh store.
   */
  canClearClientStorage(): boolean {
    if (this !== this.ownerRuntime) return this.ownerRuntime.canClearClientStorage();
    return typeof this.db?.deleteNativeStore === "function";
  }

  async clearClientStorage(): Promise<{ pendingUploads: number }> {
    if (this !== this.ownerRuntime) return this.ownerRuntime.clearClientStorage();
    if (!this.db?.deleteNativeStore) {
      throw new Error("Runtime does not support client storage reset.");
    }
    if (this.closed) {
      throw new Error(`Cannot clear client storage: native runtime is ${this.phase}`);
    }
    const deleted = this.db.deleteNativeStore();
    // The store is gone and admits nothing more; `close()` still tears this
    // runtime down (its subscriptions, link and native handle).
    this.advancePhase("storageCleared");
    return deleted;
  }

  /** This client's uploads: pending, since when, and the server's refusals. */
  uploadStatus(): UploadStatus {
    if (this !== this.ownerRuntime) return this.ownerRuntime.uploadStatus();
    if (this.closed) return NO_UPLOADS;
    return this.db?.uploadStatus?.() ?? NO_UPLOADS;
  }

  /** How far a write's upload of large values has got; see {@link Runtime}. */
  transferProgress(txId: TxId): TransferProgress | null {
    if (this !== this.ownerRuntime) return this.ownerRuntime.transferProgress(txId);
    if (this.closed) return null;
    return this.writes.get(txId)?.progress?.() ?? null;
  }

  /** Every upload under way, and the few that finished last; see {@link Runtime}. */
  transfers(): Transfer[] {
    if (this !== this.ownerRuntime) return this.ownerRuntime.transfers();
    if (this.closed) return [];
    return this.db?.transfers?.() ?? [];
  }

  /** Call `listener` with the uploads whose progress changed; see {@link Runtime}. */
  subscribeTransfers(listener: (transfers: Transfer[]) => void): () => void {
    if (this !== this.ownerRuntime) return this.ownerRuntime.subscribeTransfers(listener);
    const db = this.db;
    if (this.closed || !db?.subscribeTransfers) return () => undefined;
    const id = db.subscribeTransfers((transfers) => {
      if (!this.closed) listener(transfers);
    });
    let active = true;
    return () => {
      if (!active) return;
      active = false;
      if (!this.closed) db.unsubscribeTransfers?.(id);
    };
  }

  /** Watch the download of a value; see {@link Runtime}. */
  watchDownload(table: string, id: string, column: string): () => void {
    if (this !== this.ownerRuntime) return this.ownerRuntime.watchDownload(table, id, column);
    const db = this.db;
    if (this.closed || !db?.watchDownload) return () => undefined;
    let stopped = false;
    let watch: number | null = null;
    const unwatch = () => {
      if (watch !== null && !this.closed) db.unwatchDownload?.(watch);
    };
    void Promise.resolve(db.watchDownload(table, parseUuid(id), column)).then(
      (id) => {
        watch = id;
        if (stopped) unwatch();
      },
      () => undefined,
    );
    return () => {
      if (stopped) return;
      stopped = true;
      unwatch();
    };
  }

  /** Keep `columns` of every row a query matches offline; see {@link Runtime}. */
  async keepOffline(queryJson: string, columns: string[]): Promise<number> {
    if (this !== this.ownerRuntime) return this.ownerRuntime.keepOffline(queryJson, columns);
    const db = this.db;
    if (this.closed || !db?.keepOfflineQuery) {
      throw new Error("this runtime cannot keep values offline");
    }
    return Number(await db.keepOfflineQuery(nativeQueryInput(queryJson, this.schema), columns));
  }

  /** Stop keeping `id` offline; see {@link Runtime}. */
  async releaseOffline(id: number): Promise<void> {
    if (this !== this.ownerRuntime) return this.ownerRuntime.releaseOffline(id);
    if (this.closed) return;
    await this.db?.releaseOffline?.(id);
  }

  /** How much of keep `id`'s values this replica holds; see {@link Runtime}. */
  async keptProgress(id: number): Promise<TransferProgress | null> {
    if (this !== this.ownerRuntime) return this.ownerRuntime.keptProgress(id);
    if (this.closed) return null;
    return (await this.db?.keptProgress?.(id)) ?? null;
  }

  /** Ids of `table`'s rows with a write the server has not decided yet; see {@link Runtime}. */
  pendingUploadRows(table: string): readonly string[] | null {
    if (this !== this.ownerRuntime) return this.ownerRuntime.pendingUploadRows(table);
    if (this.closed) return null;
    return this.db?.pendingUploadRows?.(table) ?? null;
  }

  /** The latest time the link failed, and how; it stays after the link recovers. */
  lastLinkFailure(): LinkFailure | null {
    if (this !== this.ownerRuntime) return this.ownerRuntime.lastLinkFailure();
    this.noteLinkFailure();
    return this.lastFailure;
  }

  /** Record a failure the first time the link is seen failing that way. */
  private noteLinkFailure(): void {
    const link = this.upstreamLinkStatus();
    const failing = link.state === "offline" ? link.reason : null;
    if (failing === this.failingAs) return;
    this.failingAs = failing;
    const failure = linkFailureOf(link, (this.linkFailure ?? this.serverTransportError)?.message);
    if (failure) this.lastFailure = failure;
  }

  /** Observe changes of {@link upstreamLinkStatus} alone. */
  onUpstreamLinkStatusChange(listener: (link: LinkStatus) => void, signal: AbortSignal): void {
    if (this !== this.ownerRuntime) {
      this.ownerRuntime.onUpstreamLinkStatusChange(listener, signal);
      return;
    }
    this.linkStatusPublisher.subscribe(listener, signal);
    this.startNativeLinkPoll();
  }

  /** Observe changes of {@link upstreamLinkStatus} and {@link uploadStatus}. */
  onSyncStatusChange(listener: () => void, signal: AbortSignal): void {
    if (this !== this.ownerRuntime) {
      this.ownerRuntime.onSyncStatusChange(listener, signal);
      return;
    }
    this.syncStatusPublisher.subscribe(listener, signal);
    this.startNativeLinkPoll();
  }

  private readSyncStatus(): RuntimeSyncStatus {
    return { link: this.upstreamLinkStatus(), uploads: this.uploadStatus() };
  }

  private readRemoteLinkState(): RemoteLinkState {
    if (this.closed) return "unavailable";
    const nativeStatus = this.db?.nativeConnectionStatus?.();
    if (nativeStatus) {
      if (!nativeStatus.configured) return "none";
      if (nativeStatus.explicitlyOffline) return "unavailable";
      // A refused credential stops the socket until the app renews it.
      if (nativeStatus.authRejected) return "unavailable";
      if (nativeStatus.connected) {
        this.nativeLinkEverConnected = true;
        return "connected";
      }
      // The socket reported a failed connection it may still be retrying.
      if (this.serverTransportError) return "unavailable";
      // A native socket reports only whether it is connected. Before its
      // first connection that means "still connecting"; afterwards it is
      // reconnecting after a drop.
      return this.nativeLinkEverConnected ? "unavailable" : "connecting";
    }
    // Readers may wait on a first attempt (including a bootstrapping
    // server's not-ready retries), never on the recovery of a dropped link.
    switch (this.linkStatus?.phase ?? "noServer") {
      case "noServer":
        return "none";
      case "live":
        return "connected";
      case "connecting":
        return this.serverTransportError ? "unavailable" : "connecting";
      default:
        return "unavailable";
    }
  }

  async waitForUpstreamServerConnection(): Promise<void> {
    if (this !== this.ownerRuntime) {
      return await this.ownerRuntime.waitForUpstreamServerConnection();
    }
    if (!this.serverCarrierPromise) {
      if (this.serverTransportError) throw this.serverTransportError;
      return;
    }
    // Reconnects continue through an outage; once it is published, callers
    // waiting for the link reject instead of waiting for the recovery.
    if (this.linkStatus?.outagePublished && this.serverTransportError) {
      throw this.serverTransportError;
    }
    const outage = this.linkStatus?.consecutiveFailures
      ? this.waitForServerTransportError("global")
      : null;
    try {
      await (outage
        ? Promise.race([this.serverCarrierPromise, outage.promise])
        : this.serverCarrierPromise);
    } finally {
      outage?.cancel();
    }
  }

  /** @internal */
  isClosed(): boolean {
    return this.ownerRuntime.closed;
  }

  /** Whether this runtime admits no more work: any phase past `open`. */
  private get closed(): boolean {
    return this.phase !== "open";
  }

  /** Move to `next`, which must lie ahead of the current phase. */
  private advancePhase(next: NativeRuntimePhase): void {
    if (NATIVE_RUNTIME_PHASE_ORDER[next] <= NATIVE_RUNTIME_PHASE_ORDER[this.phase]) {
      throw new Error(`Native runtime cannot move from ${this.phase} back to ${next}`);
    }
    this.phase = next;
  }

  /**
   * Tear this runtime down, from any phase before `closing`: `open`,
   * `quiesced` (a lease handoff read its high-water) or `storageCleared` (its
   * store was deleted). Each of those stopped admitting work but left the
   * teardown to this call. Once `closing`, a repeated call returns at once.
   */
  async close(): Promise<void> {
    if (this !== this.ownerRuntime) {
      if (this.phase === "closed") return;
      this.advancePhase("closed");
      this.endKeyWaits();
      this.closeRuntimeState();
      return;
    }
    if (this.phase === "closing" || this.phase === "closed") return;
    // Deleting the native store already retired its foreground and encryption runtime.
    const encryption = this.phase === "storageCleared" ? undefined : this.encryptionState;
    // Stop admitting/scheduling work first, but keep every WASM receiver alive
    // until the evaluator future that may currently borrow it has unwound.
    this.advancePhase("closing");
    this.encryptionState?.handle?.stop();
    this.endKeyWaits();
    this.clearCoreDeadline();
    for (const cancel of this.pendingNativeAdmissionCancels) cancel();
    for (const cancel of this.pendingNativeReadCancels) cancel();
    await this.foregroundLeaseCapture?.catch(() => undefined);
    if (this.pendingStreamingMutations.size > 0) {
      await Promise.all(this.pendingStreamingMutations);
    }
    if (this.pendingLocalSettlements.size > 0) {
      await Promise.all(this.pendingLocalSettlements);
    }
    await this.coreOperation?.completion.catch(() => undefined);
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      try {
        if (encryption) {
          // Keep serving private-store requests while shutdown finishes, then
          // release the runtime even if the store has stopped responding.
          const deadline = new Promise<void>((resolve) => {
            timer = setTimeout(resolve, ENCRYPTION_SHUTDOWN_TIMEOUT_MS);
          });
          await Promise.race([encryption.native.encryptionCall("shutdown"), deadline]);
        }
      } finally {
        clearTimeout(timer);
        this.closeRuntimeState();
        await this.db.close?.();
      }
    } finally {
      this.advancePhase("closed");
    }
    // wasm-bindgen futures may retain this receiver after logical closure.
    // Its registered finalizer owns physical release; explicit `free()` here
    // creates a second, unsynchronised lifetime and can corrupt the WASM heap.
  }

  /**
   * Discard a runtime whose persistence epoch is no longer usable: an `open`
   * one stops at once and goes straight to `closed`, without native disposal.
   * One past `open` already admits nothing, and `close()` finishes it.
   */
  discard(): void {
    if (this.phase !== "open") return;
    this.advancePhase("closed");
    this.encryptionState?.handle?.stop();
    this.endKeyWaits();
    // Do not explicitly free the WASM wrapper here. A forced IndexedDB close
    // can reject a storage Promise while a WASM future is still unwinding;
    // freeing its receiver in that window is unsafe. Sever all runtime work
    // and let the now-unreferenced wrapper be garbage-collected instead.
    this.closeRuntimeState();
  }

  /** Drop this runtime's work and links. The caller moved its phase past `open`. */
  private closeRuntimeState(): void {
    this.clearCoreDeadline();
    for (const cancel of this.pendingNativeAdmissionCancels) cancel();
    for (const cancel of this.pendingNativeReadCancels) cancel();
    for (const [handle, subscription] of this.subscriptions) {
      this.terminateSubscription(handle, subscription);
    }
    if (this !== this.ownerRuntime) {
      this.subscriptions.clear();
      // Query and subscription futures may still be unwinding through this
      // schema-view wrapper. Eagerly freeing a wasm-bindgen receiver here is a
      // use-after-free; let GC release the Rc-backed view after those promises
      // drop their references.
      return;
    }
    for (const write of this.writes.values()) {
      write.close?.();
    }
    this.encryptionState?.serving.stop({ cancelPending: true });
    this.subscriptions.clear();
    this.claimedWaits.clear();
    this.pendingTxs.clear();
    this.completedTxs.clear();
    this.writes.clear();
    this.serverConnectionGeneration += 1;
    this.clearLinkTimer();
    this.linkAttemptId = null;
    this.settleLinkConnection(new Error("server transport disconnected"));
    this.stopNativeLinkPoll();
    this.linkChanged();
    const connectionAttempt = this.serverConnectionAttempt;
    this.serverConnectionAttempt = null;
    if (connectionAttempt) {
      this.finishServerConnectionAttempt(connectionAttempt, new Error("runtime closed"));
    }
    this.serverCarrierPromise = null;
    this.clearServerTransportErrorWaiters();
    this.resolveServerTransportWorkWaiters();
    this.peerTransportWorkListeners.clear();
    this.localSettlementListeners.clear();
    this.pendingInboundServerFrames.length = 0;
    const serverTransport = this.serverTransport;
    this.serverTransport = null;
    if (serverTransport) {
      void this.retirePeerTransport(serverTransport).catch(reportAsyncRuntimeError);
    }
    this.peerUpstreamAttached = false;
    this.serverCarrier?.close();
    this.serverCarrier = null;
  }

  /** Row identity/defaults only; physical validation and staging happen on insertion. */
  previewInsert(table: string, values: InsertValues, objectId?: string): WasmRow {
    const row = this.rowStateFromValues(
      table,
      objectId ? parseUuid(objectId) : runtimeRandomBytes(16),
      values,
    );
    return { id: row.id, values: row.values };
  }

  insert(
    table: string,
    values: InsertValues,
    _writeContext?: string | null,
    objectId?: string | null,
  ): InsertResult {
    this.assertMutationAdmission("Insert");
    const suppliedRowId = objectId ? parseUuid(objectId) : undefined;
    const addCreatorAsMember = _writeContext
      ? (JSON.parse(_writeContext) as { addCreatorAsMember?: boolean }).addCreatorAsMember
      : undefined;
    const writeSession = sessionFromWriteContext(_writeContext);
    this.applySessionClaims(writeSession);
    const writeIdentity = this.trustedWriteIdentity(writeSession);
    const attribution = this.backendAttribution(_writeContext);
    const updatedAtMs = effectiveUpdatedAtMs(_writeContext);
    const branchView = branchViewFromWriteContext(_writeContext);
    rejectAttributedBranchWrite(attribution, branchView);
    const tx = this.currentTx(_writeContext, "Insert");
    if (tx) this.assertTransactionAttribution(tx, attribution);
    const cells = encodeCellsForRow(this.table(table), values);
    if (tx) {
      this.assertTransactionWriteIdentity(tx, attribution ? undefined : writeIdentity);
      const rowId = this.db.insertInTransaction(tx.id, table, cells, {
        rowId: suppliedRowId,
        branch: branchView?.head,
        updatedAtMs: updatedAtMs ?? undefined,
        addCreatorAsMember,
      });
      if (!(rowId instanceof Uint8Array)) {
        throw new Error("Native runtime transaction insert did not return a row id");
      }
      const row = this.rowStateFromValues(table, rowId, values);
      tx.hasStagedMutations = true;
      return {
        id: row.id,
        values: row.values,
        kind: "staged",
        openTransactionId: txIdFromContext(_writeContext)!,
      };
    }
    const write = writeOrNormalizeRejection("Insert", () =>
      requireNativeWrite(
        this.db.insert(table, cells, {
          rowId: suppliedRowId,
          author: attribution ? undefined : writeIdentity,
          attribution,
          branch: branchView?.head,
          updatedAtMs: updatedAtMs ?? undefined,
          addCreatorAsMember,
        }),
      ),
    );
    return this.finishInsert(table, suppliedRowId ?? write.rowId, values, write);
  }

  async streamingMutation(
    mutation: StreamingMutationKind,
    table: string,
    values: InsertValues,
    column: string,
    source: StreamingValueSource,
    writeContext?: string | null,
    objectId?: string | null,
  ): Promise<StreamingInsertResult> {
    const begin = this.db.beginStreamingMutation;
    const operation =
      mutation === "insert" ? "Insert" : mutation === "update" ? "Update" : "Upsert";
    this.assertMutationAdmission(operation);
    const tx = this.currentTx(writeContext, operation);
    const writeSession = sessionFromWriteContext(writeContext);
    const writeIdentity = this.trustedWriteIdentity(writeSession);
    const attribution = this.backendAttribution(writeContext);
    const branchView = branchViewFromWriteContext(writeContext);
    const updatedAtMs = effectiveUpdatedAtMs(writeContext);
    const addCreatorAsMember = writeContext
      ? (JSON.parse(writeContext) as { addCreatorAsMember?: boolean }).addCreatorAsMember
      : undefined;
    rejectAttributedBranchWrite(attribution, branchView);
    if (tx) {
      this.assertTransactionAttribution(tx, attribution);
      this.assertTransactionWriteIdentity(tx, attribution ? undefined : writeIdentity);
    }
    if (!begin) throw new Error("Native runtime does not expose streaming mutations");

    const definition = this.table(table);
    const descriptor = definition.columns.find((candidate) => candidate.name === column);
    const kind = descriptor?.column_type.type;
    if (kind !== "Text" && kind !== "Json" && kind !== "Bytea") {
      throw new Error(
        `Streaming insert requires a Text, Json, or Bytea column: ${table}.${column}`,
      );
    }
    const rowId = parseUuid(objectId ?? createOpenTransactionId());
    const cells =
      mutation === "insert"
        ? encodeCellsForStreamingRow(definition, values, column, table)
        : encodeCellsForStreamingPatch(definition, values, column);
    const owner = this.ownerRuntime;
    let releaseAdmission!: () => void;
    const admission = new Promise<void>((resolve) => {
      releaseAdmission = resolve;
    });
    owner.pendingStreamingMutations.add(admission);
    const endAdmission = () => {
      releaseAdmission();
      owner.pendingStreamingMutations.delete(admission);
    };
    let opened: NativeStreamingMutation | undefined;
    let publicationOwnsUpload = false;
    try {
      // Only opening the upload can be replayed: the caller owns a one-shot source.
      const opening = this.retryAfterKey(() => {
        this.assertMutationAdmission(operation);
        this.applySessionClaims(writeSession);
        return begin.call(
          this.db,
          table,
          rowId,
          cells,
          column,
          mutation,
          attribution ? undefined : writeIdentity,
          attribution,
          updatedAtMs ?? undefined,
          branchView?.head,
          branchView?.base,
          tx?.id,
          mutation === "insert" ? addCreatorAsMember : undefined,
        );
      });
      const upload = opening instanceof Promise ? await opening : opening;
      opened = upload;
      if (tx && !upload.finishInTransaction) {
        throw new Error("This native runtime does not support streaming inside a transaction yet");
      }
      const encoder = new TextEncoder();
      const pushBounded = async (bytes: Uint8Array): Promise<void> => {
        const hostWindowBytes = 64 * 1024;
        for (let offset = 0; offset < bytes.byteLength; offset += hostWindowBytes) {
          await upload.push(bytes.subarray(offset, offset + hostWindowBytes));
        }
      };
      let pendingHighSurrogate = "";
      for await (const chunk of streamingChunks(source)) {
        if (typeof chunk === "string") {
          if (kind === "Bytea") throw new Error("Bytea streams require Uint8Array chunks");
          let text = pendingHighSurrogate + chunk;
          pendingHighSurrogate = "";
          const trailing = text.charCodeAt(text.length - 1);
          if (trailing >= 0xd800 && trailing <= 0xdbff) {
            pendingHighSurrogate = text.slice(-1);
            text = text.slice(0, -1);
          }
          if (text.length > 0) await pushBounded(encoder.encode(text));
        } else if (chunk instanceof Uint8Array) {
          if (pendingHighSurrogate) {
            await pushBounded(encoder.encode(pendingHighSurrogate));
            pendingHighSurrogate = "";
          }
          await pushBounded(chunk);
        } else {
          throw new Error("Streaming insert chunks must be strings or Uint8Array values");
        }
      }
      if (pendingHighSurrogate) await pushBounded(encoder.encode(pendingHighSurrogate));
      const previous = owner.streamingFinalization;
      const id = formatUuid(rowId);
      let finishStarted = false;
      let timer: ReturnType<typeof setTimeout>;
      const deadline = new Promise<never>((_, reject) => {
        timer = setTimeout(() => {
          if (finishStarted) {
            reject(new StreamingPublicationTimeoutError(table, id, publication));
            return;
          }
          const error = new Error("Streaming write timed out before publication started");
          error.name = "TimeoutError";
          reject(error);
        }, 10_000);
      });
      const publish = async (): Promise<StreamingInsertResult> => {
        try {
          await Promise.race([previous, deadline]);
          finishStarted = true;
          let receipt: MutationResult;
          if (tx) {
            await upload.finishInTransaction!();
            tx.hasStagedMutations = true;
            receipt = { kind: "staged", openTransactionId: tx.id };
          } else {
            receipt = this.finishMutation(await upload.finish());
          }
          return { id, ...receipt };
        } catch (error) {
          await upload.abort();
          throw error;
        } finally {
          endAdmission();
        }
      };
      publicationOwnsUpload = true;
      const publication = publish();
      // A queued timeout cannot pass its predecessor. A native finish already
      // in flight keeps its turn and foreground lease until native settlement.
      owner.streamingFinalization = Promise.allSettled([previous, publication]).then(() => {});
      try {
        return await Promise.race([publication, deadline]);
      } finally {
        clearTimeout(timer!);
      }
    } catch (error) {
      if (!publicationOwnsUpload) await opened?.abort();
      throw error;
    } finally {
      if (!publicationOwnsUpload) endAdmission();
    }
  }

  restore(
    table: string,
    objectId: string,
    values: InsertValues,
    writeContext?: string | null,
  ): InsertResult {
    this.assertMutationAdmission("Restore");
    const rowId = parseUuid(objectId);
    const writeSession = sessionFromWriteContext(writeContext);
    this.applySessionClaims(writeSession);
    const writeIdentity = this.trustedWriteIdentity(writeSession);
    const attribution = this.backendAttribution(writeContext);
    const updatedAtMs = effectiveUpdatedAtMs(writeContext);
    const branchView = branchViewFromWriteContext(writeContext);
    rejectAttributedBranchWrite(attribution, branchView);
    const tx = this.currentTx(writeContext, "Restore");
    if (tx) this.assertTransactionAttribution(tx, attribution);
    const cells = encodeCellsForRow(this.table(table), values);
    if (tx) {
      this.assertTransactionWriteIdentity(tx, attribution ? undefined : writeIdentity);
      this.db.restoreInTransaction(tx.id, table, rowId, cells, {
        branch: branchView?.head,
        updatedAtMs: updatedAtMs ?? undefined,
      });
      const row = this.rowStateFromValues(table, rowId, values);
      tx.hasStagedMutations = true;
      return {
        id: row.id,
        values: row.values,
        kind: "staged",
        openTransactionId: txIdFromContext(writeContext)!,
      };
    }
    const write = writeOrNormalizeRejection("Restore", () =>
      requireNativeWrite(
        this.db.restore(table, rowId, cells, {
          author: attribution ? undefined : writeIdentity,
          attribution,
          branch: branchView?.head,
          updatedAtMs: updatedAtMs ?? undefined,
        }),
      ),
    );
    return this.finishInsert(table, rowId, values, write);
  }

  update(
    table: string,
    objectId: string,
    values: Record<string, Value>,
    writeContext?: string | null,
  ): MutationResult {
    this.assertMutationAdmission("Update");
    const rowId = parseUuid(objectId);
    const writeSession = sessionFromWriteContext(writeContext);
    this.applySessionClaims(writeSession);
    const writeIdentity = this.trustedWriteIdentity(writeSession);
    const attribution = this.backendAttribution(writeContext);
    const updatedAtMs = effectiveUpdatedAtMs(writeContext);
    const branchView = branchViewFromWriteContext(writeContext);
    rejectAttributedBranchWrite(attribution, branchView);
    const tx = this.currentTx(writeContext, "Update");
    if (tx) this.assertTransactionAttribution(tx, attribution);
    const patch = encodeCellsForPatch(this.table(table), values);
    if (tx) {
      this.assertTransactionWriteIdentity(tx, attribution ? undefined : writeIdentity);
      // The owner queue resolves the transaction-visible preimage and merges
      // this patch. A synchronous read here can deadlock on a suspended owner.
      this.db.updateInTransaction(tx.id, table, rowId, patch, {
        head: branchView?.head,
        base: branchView?.base,
        updatedAtMs: updatedAtMs ?? undefined,
      });
      tx.hasStagedMutations = true;
      return {
        kind: "staged",
        openTransactionId: txIdFromContext(writeContext)!,
      };
    }
    const write = writeOrNormalizeRejection("Update", () =>
      requireNativeWrite(
        this.db.update(table, rowId, patch, {
          author: attribution ? undefined : writeIdentity,
          attribution,
          head: branchView?.head,
          base: branchView?.base,
          updatedAtMs: updatedAtMs ?? undefined,
        }),
      ),
    );
    return this.finishMutation(write);
  }

  updateLargeValues(
    table: string,
    objectId: string,
    values: Record<string, Value>,
    descriptors: readonly unknown[],
    writeContext?: string | null,
  ): MutationResult {
    this.assertMutationAdmission("Update");
    const rowId = parseUuid(objectId);
    const updatedAtMs = effectiveUpdatedAtMs(writeContext);
    const branchView = branchViewFromWriteContext(writeContext);
    const tx = this.currentTx(writeContext, "Update");

    // Through a branch view the edits apply to the value the view shows,
    // copying an inherited row into the head (SPEC 11 §11.4). A runtime
    // without the view-aware entrypoints refuses rather than writing the root.
    if (branchView) {
      rejectAttributedBranchWrite(this.backendAttribution(writeContext), branchView);
    }
    const viewOptions = branchView
      ? { head: branchView.head, base: branchView.base, updatedAtMs: updatedAtMs ?? undefined }
      : undefined;
    if (tx) {
      // The transaction was opened with its identity, and the core stages the
      // splices against the transaction's own view of the row, so a session
      // or attributed transaction authors them like any other staged write.
      const writeSession = sessionFromWriteContext(writeContext);
      this.applySessionClaims(writeSession);
      const writeIdentity = this.trustedWriteIdentity(writeSession);
      const attribution = this.backendAttribution(writeContext);
      this.assertTransactionAttribution(tx, attribution);
      this.assertTransactionWriteIdentity(tx, attribution ? undefined : writeIdentity);
      const patch = encodeCellsForPatch(this.table(table), values);
      if (viewOptions) {
        const updateInView = this.db.updateLargeValuesInTransactionWithOptions;
        if (!updateInView) {
          throw writeError(
            "Update",
            "typed partial-value updates in branch views are not supported by this runtime",
          );
        }
        updateInView.call(this.db, tx.id, table, rowId, patch, descriptors, viewOptions);
        tx.hasStagedMutations = true;
        return {
          kind: "staged",
          openTransactionId: txIdFromContext(writeContext)!,
        };
      }
      const updateInTransaction = this.db.updateLargeValuesInTransaction;
      if (!updateInTransaction) {
        throw writeError(
          "Update",
          "typed partial-value updates in transactions are not supported by this runtime",
        );
      }
      updateInTransaction.call(
        this.db,
        tx.id,
        table,
        rowId,
        patch,
        descriptors,
        updatedAtMs ?? undefined,
      );
      tx.hasStagedMutations = true;
      return {
        kind: "staged",
        openTransactionId: txIdFromContext(writeContext)!,
      };
    }
    // Outside a transaction the binding writes as the adapter's own identity.
    // Do not silently substitute it for a session or attributed write.
    if (largeValueWriteHasIncompatibleIdentity(writeContext, this.peerIdentity)) {
      throw new Error(
        "Partial-value updates (applyDiffs, editedFrom) do not yet support a session or attributed identity outside a transaction.",
      );
    }
    const patch = encodeCellsForPatch(this.table(table), values);
    if (viewOptions) {
      const updateInView = this.db.updateLargeValuesWithOptions;
      if (!updateInView) {
        throw new Error(
          "Partial-value updates (applyDiffs, editedFrom) in branch views are not supported by this runtime yet.",
        );
      }
      const write = writeOrNormalizeRejection("Update", () =>
        updateInView.call(this.db, table, rowId, patch, descriptors, viewOptions),
      );
      return this.finishMutation(write);
    }
    const updateLargeValues = this.db.updateLargeValues;
    if (!updateLargeValues) {
      throw new Error("Native runtime does not support typed partial-value updates.");
    }
    const write = writeOrNormalizeRejection("Update", () =>
      updateLargeValues.call(this.db, table, rowId, patch, descriptors, updatedAtMs ?? undefined),
    );
    return this.finishMutation(write);
  }

  upsert(
    table: string,
    objectId: string,
    values: InsertValues,
    writeContext?: string | null,
  ): MutationResult {
    this.assertMutationAdmission("Upsert");
    const rowId = parseUuid(objectId);
    const definition = this.table(table);
    const writeSession = sessionFromWriteContext(writeContext);
    this.applySessionClaims(writeSession);
    const writeIdentity = this.trustedWriteIdentity(writeSession);
    const attribution = this.backendAttribution(writeContext);
    const updatedAtMs = effectiveUpdatedAtMs(writeContext);
    const branchView = branchViewFromWriteContext(writeContext);
    rejectAttributedBranchWrite(attribution, branchView);
    const tx = this.currentTx(writeContext, "Upsert");
    if (tx) this.assertTransactionAttribution(tx, attribution);
    // Rust resolves existence, defaults, and patch merging against the
    // transaction's own state, just as it does for ordinary upserts.
    let cells: Uint8Array;
    try {
      cells = encodeCellsForPatch(definition, values);
    } catch (error) {
      throw writeError("Upsert", normalizeWriteSetupMessage(errorMessage(error)));
    }
    if (tx) {
      this.assertTransactionWriteIdentity(tx, attribution ? undefined : writeIdentity);
      this.db.upsertInTransaction(tx.id, table, rowId, cells, {
        head: branchView?.head,
        base: branchView?.base,
        updatedAtMs: updatedAtMs ?? undefined,
      });
      tx.hasStagedMutations = true;
      return {
        kind: "staged",
        openTransactionId: txIdFromContext(writeContext)!,
      };
    }
    const write = writeOrNormalizeRejection("Upsert", () =>
      requireNativeWrite(
        this.db.upsert(table, rowId, cells, {
          author: attribution ? undefined : writeIdentity,
          attribution,
          head: branchView?.head,
          base: branchView?.base,
          updatedAtMs: updatedAtMs ?? undefined,
        }),
      ),
    );
    return this.finishMutation(write);
  }

  delete(table: string, objectId: string, writeContext?: string | null): MutationResult {
    this.assertMutationAdmission("Delete");
    this.table(table);
    const rowId = parseUuid(objectId);
    const writeSession = sessionFromWriteContext(writeContext);
    this.applySessionClaims(writeSession);
    const writeIdentity = this.trustedWriteIdentity(writeSession);
    const attribution = this.backendAttribution(writeContext);
    const updatedAtMs = effectiveUpdatedAtMs(writeContext);
    const branchView = branchViewFromWriteContext(writeContext);
    rejectAttributedBranchWrite(attribution, branchView);
    const tx = this.currentTx(writeContext, "Delete");
    if (tx) this.assertTransactionAttribution(tx, attribution);
    if (tx) {
      this.assertTransactionWriteIdentity(tx, attribution ? undefined : writeIdentity);
      this.db.deleteInTransaction(tx.id, table, rowId, {
        head: branchView?.head,
        base: branchView?.base,
        updatedAtMs: updatedAtMs ?? undefined,
      });
      tx.hasStagedMutations = true;
      return {
        kind: "staged",
        openTransactionId: txIdFromContext(writeContext)!,
      };
    }
    const write = writeOrNormalizeRejection("Delete", () =>
      requireNativeWrite(
        this.db.delete(table, rowId, {
          author: attribution ? undefined : writeIdentity,
          attribution,
          head: branchView?.head,
          base: branchView?.base,
          updatedAtMs: updatedAtMs ?? undefined,
        }),
      ),
    );
    return this.finishMutation(write);
  }

  canInsertLocally(table: string, values: InsertValues, session?: Session): PermissionAdvice {
    void table;
    void values;
    void session;
    return "unknown";
  }

  canReadLocally(table: string, objectId: string, session?: Session): PermissionAdvice {
    void table;
    void objectId;
    void session;
    return "unknown";
  }

  canUpdateLocally(
    table: string,
    objectId: string,
    values: Record<string, Value>,
    session?: Session,
  ): PermissionAdvice {
    void table;
    void objectId;
    void values;
    void session;
    return "unknown";
  }

  canDeleteLocally(table: string, objectId: string, session?: Session): PermissionAdvice {
    void table;
    void objectId;
    void session;
    return "unknown";
  }

  private isScopedPermissionAdvice(session?: Session): boolean {
    // #2614: scope intents currently carry the authenticated connection's identity,
    // not an immutable per-request binding. Never answer a user-scoped call
    // with the shared backend connection's SYSTEM authority.
    if (this.readAuthorizationHost !== "trusted-serving" || !session) return false;
    return !(
      this.trustedBackend &&
      session.issuer === SYSTEM_SESSION_ISSUER &&
      session.user_id === SYSTEM_AUTHOR_ID &&
      isTrustedReservedSession(session, trustedReservedSessionToken(session))
    );
  }

  /** Backend-only conversion of a public session into the immutable native
   * binding carried by one advice request. */
  private delegatedPermissionAdviceSession(session?: Session): RuntimeSession | null {
    if (!this.trustedBackend || !session || !this.isScopedPermissionAdvice(session)) return null;
    try {
      return readSession(JSON.stringify(session));
    } catch {
      return null;
    }
  }

  /**
   * The Inspector's `explain`: for each of `rows` of `table`, which clauses
   * of its read policy (the arms of its top-level `Or`) hold for `session`.
   * Backend only.
   */
  explainReadClauses(table: string, rows: string[], session: Session): ExplainedRows {
    if (!this.trustedBackend) throw new Error("explain runs only on a trusted backend");
    const explain = this.db.explainReadClauses;
    if (!explain) throw new Error("explain is not supported yet by this runtime");
    const native = readSession(JSON.stringify(session));
    if (!native?.identity) throw new Error("explain needs a user to explain for");
    return explain.call(this.db, table, rows, native.identity, native.claims);
  }

  requestInsertPermissionAdvice(
    table: string,
    values: InsertValues,
    session?: Session,
  ): Promise<PermissionAdvice> {
    if (this.isScopedPermissionAdvice(session) && !this.trustedBackend)
      return Promise.resolve("unknown");
    const delegated = this.delegatedPermissionAdviceSession(session);
    if (this.isScopedPermissionAdvice(session) && !delegated) return Promise.resolve("unknown");
    const request = this.db.requestInsertPermissionAdvice;
    if (!request) return Promise.resolve("unknown");
    const cells = encodeCellsForRow(this.table(table), values, table);
    return this.withPermissionAdviceTimeout(() =>
      request.call(this.db, table, cells, delegated?.identity, delegated?.claims),
    );
  }

  requestReadPermissionAdvice(
    table: string,
    objectId: string,
    session?: Session,
  ): Promise<PermissionAdvice> {
    if (this.isScopedPermissionAdvice(session) && !this.trustedBackend)
      return Promise.resolve("unknown");
    const delegated = this.delegatedPermissionAdviceSession(session);
    if (this.isScopedPermissionAdvice(session) && !delegated) return Promise.resolve("unknown");
    const request = this.db.requestReadPermissionAdvice;
    if (!request) return Promise.resolve("unknown");
    return this.withPermissionAdviceTimeout(() =>
      request.call(this.db, table, parseUuid(objectId), delegated?.identity, delegated?.claims),
    );
  }

  requestUpdatePermissionAdvice(
    table: string,
    objectId: string,
    values: Record<string, Value>,
    session?: Session,
  ): Promise<PermissionAdvice> {
    if (this.isScopedPermissionAdvice(session) && !this.trustedBackend)
      return Promise.resolve("unknown");
    const delegated = this.delegatedPermissionAdviceSession(session);
    if (this.isScopedPermissionAdvice(session) && !delegated) return Promise.resolve("unknown");
    const request = this.db.requestUpdatePermissionAdvice;
    if (!request) return Promise.resolve("unknown");
    const patch = encodeCellsForPatch(this.table(table), values);
    return this.withPermissionAdviceTimeout(() =>
      request.call(
        this.db,
        table,
        parseUuid(objectId),
        patch,
        delegated?.identity,
        delegated?.claims,
      ),
    );
  }

  requestDeletePermissionAdvice(
    table: string,
    objectId: string,
    session?: Session,
  ): Promise<PermissionAdvice> {
    if (this.isScopedPermissionAdvice(session) && !this.trustedBackend)
      return Promise.resolve("unknown");
    const delegated = this.delegatedPermissionAdviceSession(session);
    if (this.isScopedPermissionAdvice(session) && !delegated) return Promise.resolve("unknown");
    const request = this.db.requestDeletePermissionAdvice;
    if (!request) return Promise.resolve("unknown");
    return this.withPermissionAdviceTimeout(() =>
      request.call(this.db, table, parseUuid(objectId), delegated?.identity, delegated?.claims),
    );
  }

  /**
   * @internal Serve one of a thin session's transaction requests (its wire
   * frame) as the backend's client linked to the core as that session
   * (SPEC 8.14); the answer is the response frame. A commit answers once the
   * core accepted it. One request at a time.
   */
  serveThinTransaction(request: Uint8Array): Promise<Uint8Array> {
    if (this !== this.ownerRuntime) return this.ownerRuntime.serveThinTransaction(request);
    if (this.closed) return Promise.reject(runtimeClosedError("the native runtime is closed"));
    if (!this.db.serveThinTransaction)
      return Promise.reject(new Error("this native binding serves no thin transactions"));
    const served = this.db.serveThinTransaction(request);
    this.scheduleCoreTick();
    return this.awaitNativeRead(served);
  }

  /** @internal End the thin session's open transactions: nothing of them reached the core. */
  async releaseThinTransactions(): Promise<void> {
    if (this !== this.ownerRuntime) return this.ownerRuntime.releaseThinTransactions();
    if (this.closed || !this.db.releaseThinTransactions) return;
    const released = this.db.releaseThinTransactions();
    this.scheduleCoreTick();
    await this.awaitNativeRead(released);
  }

  captureSnapshot(): Promise<SnapshotRef> {
    if (this !== this.ownerRuntime) return this.ownerRuntime.captureSnapshot();
    if (this.closed)
      return Promise.reject(
        runtimeClosedError("Cannot capture a snapshot: native runtime is closed"),
      );
    if (!this.db.captureSnapshot) return Promise.reject(new UnsupportedSnapshotError());
    const captured = this.db.captureSnapshot();
    this.scheduleCoreTick();
    return this.awaitNativeRead(captured).then((bytes) =>
      parseSnapshotRef(textDecoder.decode(bytes)),
    );
  }

  beginTransaction(
    kind: TransactionKind,
    id: OpenTransactionId,
    sessionJson?: string | null,
  ): OpenTransactionId {
    if (this !== this.ownerRuntime) {
      return this.ownerRuntime.beginTransaction(kind, id, sessionJson);
    }
    if (this.closed) {
      throw runtimeClosedError("Begin transaction failed: native runtime is closed");
    }
    if (this.pendingTxs.has(id) || this.completedTxs.has(id)) {
      throw new Error(`Begin transaction failed: transaction ${id} has already been opened`);
    }
    const session = sessionFromWriteContext(sessionJson);
    this.applySessionClaims(session);
    // The native core binds a serializable transaction's identity at begin. Keep
    // the trusted-serving subject here so every staged operation and its
    // commit are authorized as that one subject.
    const identity = this.trustedWriteIdentity(session);
    const attribution = this.backendAttribution(sessionJson);
    const admission = attribution ? undefined : identity;
    this.db.beginTransaction(id, kind, admission, attribution);
    this.pendingTxs.set(id, {
      id,
      kind,
      identity: admission,
      requestSession: admission ? (session ?? undefined) : undefined,
      attribution,
      hasStagedMutations: false,
    });
    return id;
  }

  hasStagedTransactionWrites(openTransactionId: OpenTransactionId): boolean | undefined {
    if (this !== this.ownerRuntime)
      return this.ownerRuntime.hasStagedTransactionWrites(openTransactionId);
    return this.pendingTxs.get(openTransactionId)?.hasStagedMutations;
  }

  commitTransaction(openTransactionId: OpenTransactionId): TxId {
    if (this !== this.ownerRuntime) return this.ownerRuntime.commitTransaction(openTransactionId);
    if (this.closed) {
      throw runtimeClosedError("Commit transaction failed: native runtime is closed");
    }
    const pending = this.pendingTxs.get(openTransactionId);
    if (!pending) {
      throw new Error(commitTransactionMessage(openTransactionId, this.completedTxs));
    }
    if (!pending.hasStagedMutations && pending.kind === "mergeable") {
      throw new Error(
        "Commit transaction failed: empty mergeable transaction has no committed unit; roll it back instead",
      );
    }
    const write = this.db.commitTransaction(openTransactionId, pending.kind);
    this.pendingTxs.delete(openTransactionId);
    this.completedTxs.set(openTransactionId, {
      kind: pending.kind,
      state: "committed",
    });
    this.pumpSubscriptions();
    this.scheduleServerPump();
    this.notifyPeerTransportWork();
    const txId = recordWrite(write, this.writes);
    if (this.nonDurableClient) this.trackLocalSettlement(txId);
    return txId;
  }

  async waitForTransaction(
    txId: TxId | Promise<TxId>,
    tier: string,
    options: RuntimeWriteWaitOptions = {},
  ): Promise<void> {
    if (this !== this.ownerRuntime) {
      return this.ownerRuntime.waitForTransaction(txId, tier, options);
    }
    if (typeof txId !== "string") txId = await txId;
    const write = this.writes.get(txId);
    if (!write) {
      throw new Error(`Wait for transaction failed: unknown transaction ${txId}`);
    }
    // Claim the error as soon as the transaction ID is available, before any
    // readiness or transport awaits. Reuse this wait across transport wakes.
    const settlement = options.observeOnly ? write.wait(tier, true) : write.wait(tier);
    // Readiness can outlive a rejected settlement. Observe it now so the host
    // never sees an unhandled Promise rejection while readiness is pending.
    void settlement.catch(() => undefined);
    if (options.observeOnly) return this.settleWait(txId, tier, settlement, options);
    const claims = this.claimWait(txId, tier, settlement);
    let refused: { error: unknown } | undefined;
    void settlement.catch((error: unknown) => {
      refused = { error };
    });
    try {
      await this.settleWait(txId, tier, settlement, options);
    } catch (error) {
      // Reported if it fails with what its settlement did, whatever the code
      // (`settleWait` gives the known ones a `kind`). An abort, a transport
      // failure, closing the runtime or a failure of this device's own store
      // says nothing of a refusal, which may still come.
      const { kind, code } = (error ?? {}) as { kind?: unknown; code?: unknown };
      if (refused && (kind === "rejected" || (error === refused.error && code !== "storage")))
        claims.reported = true;
      throw error;
    } finally {
      claims.open--;
      this.deliverMissedRejection(txId, claims);
    }
  }

  /** Counts a caller's wait for `txId`, until `settlement` says its outcome. */
  private claimWait(txId: TxId, tier: string, settlement: Promise<unknown>): ClaimedWaits {
    let claims = this.claimedWaits.get(txId);
    if (!claims) {
      claims = { open: 0, unsettled: 0, reported: false, missed: null };
      this.claimedWaits.set(txId, claims);
    }
    const counted = claims;
    counted.open++;
    counted.unsettled++;
    void settlement.then(
      () => {
        // No rejection of it is claimed: it reached every tier waited for, or
        // the server accepted it, whatever became of the local waits.
        if (--counted.unsettled === 0 || tier === "global") this.claimedWaits.delete(txId);
      },
      () => {
        // The rejection's event takes the entry, unless it came before or has
        // nobody to go to. One held for a wait still needs it.
        if (counted.missed) return;
        if (this.deliveredMutationErrors.has(txId) || !this.mutationErrorCallback)
          this.claimedWaits.delete(txId);
      },
    );
    return counted;
  }

  /** Hands on a rejection held for waits that all ended without reporting it. */
  private deliverMissedRejection(txId: TxId, claims: ClaimedWaits): void {
    const event = claims.missed;
    if (!event || (claims.open > 0 && !claims.reported)) return;
    claims.missed = null;
    this.claimedWaits.delete(txId);
    // A closed runtime reports nothing more.
    if (this.closed) return;
    try {
      this.emitMutationError(claims.reported ? event : { ...event, handled: false });
    } catch (error) {
      // A listener that throws must not change how a wait ends.
      console.error("A Jazz mutation error listener threw", error);
    }
  }

  private async settleWait(
    txId: TxId,
    tier: string,
    settlement: Promise<unknown>,
    options: RuntimeWriteWaitOptions,
  ): Promise<void> {
    const { signal } = options;
    if (options.ready) {
      if (signal) {
        // A wait abandoned while readiness is pending must not park here.
        let wake!: () => void;
        const aborted = new Promise<void>((resolve) => {
          wake = () => resolve();
          signal.addEventListener("abort", wake, { once: true });
        });
        try {
          await Promise.race([options.ready, aborted]);
        } finally {
          signal.removeEventListener("abort", wake);
        }
      } else {
        await options.ready;
      }
    }
    // One continuation for every pass: a pass that wakes for transport work
    // must not leave another one behind on a settlement that may take long.
    const settled = settlement.then(() => "settled" as const);
    void settled.catch(() => undefined);
    // An outage the client keeps retrying delays the settlement; only a
    // terminal transport failure, closing the runtime or the caller's signal
    // ends the wait (#3923).
    for (;;) {
      if (this.closed)
        throw runtimeClosedError("Wait for transaction failed: native runtime is closed");
      signal?.throwIfAborted();
      this.throwServerTransportErrorForTier(tier, true);
      const observedServerWorkEpoch = this.serverTransportWorkEpoch;
      this.startServerPump();
      this.throwServerTransportErrorForTier(tier, true);
      const transportError = this.waitForServerTransportError(tier, true);
      const transportWork = this.waitForServerTransportWork(tier, observedServerWorkEpoch);
      const storageFailure = this.waitForLocalStorageFailure(tier);
      let stopAbortWake: (() => void) | undefined;
      try {
        const wakes: Array<Promise<"settled" | "work"> | Promise<never>> = [settled];
        if (transportError) wakes.push(transportError.promise);
        if (storageFailure) wakes.push(storageFailure.promise);
        if (transportWork) wakes.push(transportWork.promise.then(() => "work" as const));
        if (signal) {
          wakes.push(
            new Promise<"work">((resolve) => {
              const wake = () => resolve("work");
              signal.addEventListener("abort", wake, { once: true });
              stopAbortWake = () => signal.removeEventListener("abort", wake);
            }),
          );
        }
        if ((await Promise.race(wakes)) === "settled") {
          this.pumpSubscriptions();
          return;
        }
      } catch (error) {
        const rejected = rejectedWaitError(txId, error);
        if (rejected) {
          throw rejected;
        }
        throw error;
      } finally {
        stopAbortWake?.();
        transportError?.cancel();
        transportWork?.cancel();
        storageFailure?.cancel();
      }
    }
  }

  rollbackTransaction(openTransactionId: OpenTransactionId): Promise<boolean> {
    if (this !== this.ownerRuntime) return this.ownerRuntime.rollbackTransaction(openTransactionId);
    const pending = this.pendingTxs.get(openTransactionId);
    if (!pending) {
      throw new Error(rollbackTransactionMessage(openTransactionId, this.completedTxs));
    }
    try {
      this.db.rollbackTransaction(openTransactionId);
    } finally {
      this.pendingTxs.delete(openTransactionId);
    }
    this.completedTxs.set(openTransactionId, {
      kind: pending.kind,
      state: "rolled_back",
    });
    return Promise.resolve(true);
  }

  async query(
    queryJson: string,
    sessionJson?: string | null,
    tier?: string | null,
    optionsJson?: string | null,
  ): Promise<unknown> {
    if (this.closed || this.ownerRuntime.closed)
      throw runtimeClosedError("Native runtime is closed");
    assertSupportedReadOptions(tier, optionsJson);
    this.noteFirstLoadWait(optionsJson);
    assertTransactionReadOpen(optionsJson, this.pendingTxs, this.completedTxs);
    const session = readSession(sessionJson);
    assertNoUnsupportedPermissionIntrospection(queryJson);
    const coreQueryJson = addNestedOuterColumns(queryJson);
    const pendingTx = pendingTxFromOptions(optionsJson, this.pendingTxs);
    // Browser runtimes still materialize row bodies from their in-memory
    // cache, but a remote/global read must keep its requested tier while doing
    // so. The settled membership from the worker is the authorization
    // boundary; lowering it to Local here would re-scan cached rows that a
    // fresh remote receipt had just removed.
    const opts = readOptions(tier, queryIncludesDeleted(coreQueryJson), optionsJson);
    const readContext = this.nativeReadContext(session, pendingTx);
    const query = nativeQueryInput(coreQueryJson, this.schema);
    await this.ensureClientSessionClaims(session);
    await this.waitForStrictRemoteQueryTransport(tier);
    await this.processPendingPeerActivityBeforeRead();
    if (this.closed || this.ownerRuntime.closed) return [];
    if (!pendingTx) {
      this.attachLocalReadCoverageInBackground(tier, query, session);
    }
    this.emitQueryCoverageTrace("attach");
    // Rows the read left out because they could not be decrypted: kept
    // with the result it returns (see `unreadableRows`).
    let unreadable: UnreadableRow[] | undefined;
    // A read of the past also says the position it was answered at.
    let answered: number | null | undefined;
    const leftOut = (rows: UnreadableRow[] | null, at: number | null) => {
      if (rows) unreadable = rows;
      answered = at;
    };
    if (queryHasArraySubqueries(coreQueryJson)) {
      const payload = await this.readRowsForContextAsync(
        query,
        opts,
        readContext,
        pendingTx?.id,
        leftOut,
      );
      this.emitQueryCoverageTrace("covered");
      return withAnsweredAt(
        withUnreadable(
          rowsFromRelationSnapshot(
            readRelationSnapshot(payload),
            this.schema,
            subscriptionOutputColumns(coreQueryJson, this.schema).rootColumns,
          ),
          unreadable,
        ),
        answered,
      );
    }
    const projectedColumns = subscriptionOutputColumns(coreQueryJson, this.schema).rootColumns;
    const rows = await this.readPlainRows(query, opts, session ?? undefined, pendingTx, leftOut);
    this.emitQueryCoverageTrace("covered");
    return withAnsweredAt(
      withUnreadable(
        rowsFromBatches(readRowBatches(rows), this.schema, projectedColumns),
        unreadable,
      ),
      answered,
    );
  }

  createSubscription(
    queryJson: string,
    sessionJson?: string | null,
    tier?: string | null,
    optionsJson?: string | null,
  ): number {
    assertSupportedReadOptions(tier, optionsJson);
    this.noteFirstLoadWait(optionsJson);
    const session = readSession(sessionJson);
    const readContext = this.nativeReadContext(session);
    assertNoUnsupportedPermissionIntrospection(queryJson);
    const handle = this.nextSubscriptionId++;
    const opts = readOptions(tier, queryIncludesDeleted(queryJson), optionsJson);
    this.subscriptions.set(handle, {
      openingAbort: new AbortController(),
      reading: false,
      outputColumns: subscriptionOutputColumns(queryJson, this.schema),
      tier: tier ?? "local-first",
      cancelled: false,
    });
    const subscription = this.subscriptions.get(handle)!;
    const columns = subscription.outputColumns;
    subscription.spaces =
      (columns &&
        this.ownerRuntime.encryptionState?.uses.forSubscription(
          columns.rootTable,
          columns.rootColumns,
        )) ||
      undefined;
    const query = nativeQueryInput(queryJson, this.schema);
    const install = (native: ReadableStream<unknown> | Subscription) => {
      const source = subscriptionSource(native);
      if (subscription.cancelled || this.closed || this.ownerRuntime.closed) {
        closeSubscriptionSource(source);
        return;
      }
      subscription.source = source;
      if (subscription.callback) this.startSubscriptionReader(handle, subscription);
    };
    const fail = (error: unknown) => {
      if (!subscription.cancelled)
        this.failSubscription(
          subscription,
          error instanceof Error ? error : new Error(String(error)),
        );
    };
    const open = () => {
      if (this.closed || this.ownerRuntime.closed)
        throw runtimeClosedError("Native runtime is closed");
      if (subscription.cancelled) throw new Error("native operation was cancelled");
      const native = this.subscribeForContext(query, opts, readContext);
      return isPendingNativeOperation<ReadableStream<unknown> | Subscription>(native)
        ? this.awaitNativeOperation(native, subscription.openingAbort!.signal)
        : native;
    };
    try {
      const claims = this.ensureClientSessionClaims(session);
      const opening = claims instanceof Promise ? claims.then(open) : open();
      if (opening instanceof Promise) void opening.then(install).catch(fail);
      else install(opening);
    } catch (error) {
      fail(error);
    }
    return handle;
  }

  executeSubscription(handle: number, onUpdate: (delta: RuntimeSubscriptionDelta) => void): void;
  executeSubscription(
    handle: number,
    onUpdate: (result: RuntimeSubscriptionDelta | Error) => void,
  ): void;
  executeSubscription(handle: number, onUpdate: Function): void {
    const subscription = this.subscriptions.get(handle);
    if (!subscription) return;
    if (subscription.callback) throw new Error("Subscription has already been activated");
    const deliver = onUpdate as (result: RuntimeSubscriptionDelta | Error) => void;
    const spaces = subscription.spaces;
    subscription.callback = spaces
      ? (result) => {
          if (!(result instanceof Error)) spaces.observe(result);
          deliver(result);
        }
      : deliver;
    if (subscription.terminalError) {
      this.deliverSubscriptionFailure(subscription);
      return;
    }
    this.startSubscriptionReader(handle, subscription);
  }

  unsubscribe(handle: number): void {
    const subscription = this.subscriptions.get(handle);
    if (!subscription) return;
    this.terminateSubscription(handle, subscription);
  }

  connect(url: string, authJson: string): void {
    if (this !== this.ownerRuntime) return this.ownerRuntime.connect(url, authJson);
    if (this.db?.reconnectNativeUpstream) {
      // The admitted native host owns the endpoint and credentials. The JS
      // connection manager controls lifecycle only, never a parallel socket.
      this.db.reconnectNativeUpstream();
      this.nativeLinkEverConnected = false;
      this.linkChanged();
      return;
    }
    const normalizedAuthJson = normalizeBackendWebSocketAuth(authJson);
    this.assertCredentialKeepsPrincipal(normalizedAuthJson);
    // Validate synchronously before retiring the current transport. Callers
    // historically observe an incompatible native binding at connect() time.
    this.nativeWireFeatures();
    this.link ??= this.createUpstreamLink();
    this.serverEndpointUrl = url;
    this.serverAuthJson = normalizedAuthJson;
    this.linkCloseReason = "server transport replaced";
    // A new attempt, with a wait window of its own.
    this.reportedConnecting = null;
    // An explicit connect replaces any current attempt and tries at once,
    // even after a refused credential or a fatal failure.
    this.stepLink(
      this.linkStatus && this.linkStatus.phase !== "noServer"
        ? { type: "setOffline", offline: false }
        : { type: "serverConfigured", configured: true },
    );
  }

  private createUpstreamLink(): NativeUpstreamLink {
    if (!this.db.createUpstreamLink) {
      throw new Error(
        "native runtime binding does not expose the upstream link machine; install the matching Jazz native runtime package",
      );
    }
    return this.db.createUpstreamLink(Math.floor(Math.random() * Number.MAX_SAFE_INTEGER));
  }

  /** Step the shared link machine with `input` and carry out what it decides. */
  private stepLink(input: UpstreamLinkInput): void {
    // Carrying out an action can end an attempt synchronously; its input
    // waits for the current step instead of interleaving with it.
    this.linkInputs.push(input);
    if (this.linkStepping) return;
    this.linkStepping = true;
    try {
      for (let next = this.linkInputs.shift(); next; next = this.linkInputs.shift()) {
        if (this.closed || !this.link) continue;
        const step = JSON.parse(
          this.link.handle(Date.now(), JSON.stringify(next)),
        ) as UpstreamLinkStep;
        const previous = this.linkStatus;
        this.linkStatus = step.status;
        for (const action of step.actions) this.runLinkAction(action);
        this.applyLinkStatus(previous, step.status);
        // The refusal is published before the app hears of it, so a client
        // with no renewer can end the waits it holds (#3923).
        for (const event of step.events) {
          if (event.type === "authFailed") {
            if (endsVerificationWait(mapAuthReason(event.reason)))
              this.noteAuthRefused(event.message || event.reason);
            this.authFailureCallback?.(event.reason, event.message);
          } else if (event.type === "authRestored") {
            this.noteAuthRestored();
          }
        }
        this.linkChanged();
      }
    } catch (error) {
      // Inputs queued behind a failed step belong to a link state that no
      // longer holds; never replay them.
      this.linkInputs.length = 0;
      throw error;
    } finally {
      this.linkStepping = false;
    }
  }

  private runLinkAction(action: UpstreamLinkStep["actions"][number]): void {
    switch (action.type) {
      case "connect":
        this.runLinkAttempt(action.attempt);
        return;
      case "close": {
        if (this.linkAttemptId === action.attempt) this.linkAttemptId = null;
        const attempt = this.serverConnectionAttempt;
        if (attempt?.id === action.attempt) {
          this.finishServerConnectionAttempt(attempt, new Error(this.linkCloseReason), false);
        }
        this.pendingInboundServerFrames.length = 0;
        this.serverPumpScheduled = false;
        this.serverPumpAgain = false;
        return;
      }
      case "armTimer": {
        this.clearLinkTimer();
        const token = action.token;
        const handle = setTimeout(() => {
          if (this.linkTimer?.token !== token) return;
          this.linkTimer = null;
          this.stepLink({ type: "timerFired", token });
        }, action.afterMs);
        this.linkTimer = { token, handle };
        return;
      }
      case "cancelTimer":
        if (this.linkTimer?.token === action.token) this.clearLinkTimer();
        return;
    }
  }

  /** Publish what the link's new status means for readers and subscriptions. */
  private applyLinkStatus(previous: UpstreamLinkStatus | null, next: UpstreamLinkStatus): void {
    const failure = this.linkFailure ?? new Error(next.reason ?? "server transport failed");
    switch (next.phase) {
      case "live":
        // Writes' Global waits armed through the outage keep waiting.
        if (previous?.outagePublished) this.forgetServerTransportError();
        // Admitted: whatever refused the credential before holds no more.
        if (previous?.phase !== "live") this.authRestoredCallback?.();
        return;
      case "connecting":
      case "backoff":
        // Waiters for the connection follow the retries.
        if (!this.linkConnection) this.awaitLinkConnection();
        // The outage is reported once so Global waits do not hang; remote
        // subscriptions stay open and resume on the reconnect.
        if (next.outagePublished && !previous?.outagePublished) {
          this.handleServerTransportError(new Error(failure.message), undefined, true);
        }
        return;
      case "awaitingCredential":
      case "stopped":
        if (previous?.phase !== next.phase) {
          // A refused credential the app renews leads to a reconnect, as an
          // outage does: writes' Global waits and remote subscriptions wait
          // for it (#3923).
          const renewable = next.phase === "awaitingCredential" && !next.terminal;
          this.handleServerTransportError(failure, undefined, renewable);
          this.serverTransportErrorAwaitsAuth = renewable;
          this.settleLinkConnection(failure);
        }
        return;
      case "offline":
      case "noServer":
        this.settleLinkConnection(new Error("server transport disconnected"));
        return;
    }
  }

  /** Make `serverCarrierPromise` wait for the link's next admission. */
  private awaitLinkConnection(): void {
    const connection = new Promise<WebSocketCarrier>((resolve, reject) => {
      this.linkConnection = { resolve, reject };
    });
    // Waiters observe the outcome; an unobserved failure is reported as a
    // transport error instead.
    connection.catch(() => undefined);
    this.serverCarrierPromise = connection;
  }

  /** Fail the pending connection, or resolve it with `carrier`. */
  private settleLinkConnection(outcome: Error | WebSocketCarrier): void {
    const connection = this.linkConnection;
    this.linkConnection = null;
    if (outcome instanceof Error) {
      this.serverCarrierPromise = null;
      connection?.reject(outcome);
    } else {
      this.serverCarrierPromise = Promise.resolve(outcome);
      connection?.resolve(outcome);
    }
  }

  private clearLinkTimer(): void {
    if (this.linkTimer) clearTimeout(this.linkTimer.handle);
    this.linkTimer = null;
  }

  /** Report the end of `attempt` to the link machine, once. */
  private endLinkAttempt(
    attempt: ServerConnectionAttempt,
    error: Error,
    failure: UpstreamLinkFailure,
  ): void {
    if (attempt.finished) return;
    const current = attempt.id === this.linkAttemptId;
    // Retire the attempt before any suspended pump or handshake can report
    // its close. Native subscriptions survive the detach.
    this.finishServerConnectionAttempt(attempt, error, false);
    if (!current || this.closed) return;
    this.linkAttemptId = null;
    // Frames the retired socket buffered belong to its channel state, not
    // the next connection's.
    this.pendingInboundServerFrames.length = 0;
    this.linkFailure = error;
    try {
      this.stepLink({ type: "ended", attempt: attempt.id, failure });
    } finally {
      this.linkFailure = null;
    }
  }

  /** Open the socket for link attempt `id` once its predecessors are retired. */
  private runLinkAttempt(id: number): void {
    this.linkAttemptId = id;
    if (!this.linkConnection) this.awaitLinkConnection();
    const url = this.serverEndpointUrl;
    const authJson = this.serverAuthJson;
    void (async () => {
      // Every attempt waits for the same retirements; a failed one stays in
      // place, so it keeps blocking later attempts too.
      for (
        let retirement = this.serverReplacementRetirement;
        retirement;
        retirement = this.serverReplacementRetirement
      ) {
        await retirement;
        if (this.serverReplacementRetirement === retirement) {
          this.serverReplacementRetirement = null;
        }
      }
      if (this.closed || this.linkAttemptId !== id || url === null || authJson === null) return;
      this.startServerConnection(id, url, authJson);
    })().catch((error: unknown) => {
      if (this.closed || this.linkAttemptId !== id) return;
      this.linkAttemptId = null;
      const failure = error instanceof Error ? error : new Error(errorMessage(error));
      this.linkFailure = failure;
      try {
        this.stepLink({
          type: "ended",
          attempt: id,
          failure: { kind: "fatal", message: failure.message },
        });
      } finally {
        this.linkFailure = null;
      }
    });
  }

  /** One connection attempt: open, negotiate, admit, then report to the link. */
  private startServerConnection(id: number, url: string, normalizedAuthJson: string): void {
    this.serverConnectionGeneration += 1;
    const generation = this.serverConnectionGeneration;
    const features = this.nativeWireFeatures();
    const transportIdentity = peerIdentityForWebSocketAuth(normalizedAuthJson, this.peerIdentity);
    // A published outage stays visible to Global readers until a retry
    // actually reconnects; each failed attempt must not hide it again.
    if (!this.linkStatus?.outagePublished) this.forgetServerTransportError();
    this.upstreamRefusal = null;
    this.linkChanged();
    let resolveTerminal!: (error: Error) => void;
    const terminal = new Promise<Error>((resolve) => {
      resolveTerminal = resolve;
    });
    let attempt: ServerConnectionAttempt | null = null;
    const end = (error: WireError) => {
      if (!attempt) return;
      // A link whose transport already failed terminally is not retried
      // behind that published error.
      const failure =
        this.serverTransportError && !this.linkStatus?.outagePublished
          ? { kind: "fatal" as const, message: error.message }
          : upstreamLinkFailure(error, attempt.carrier.hasNegotiated);
      if (!attempt.finished) attempt.socketDropped = isSocketDropWireError(error);
      this.endLinkAttempt(attempt, new Error(error.message), failure);
    };
    const carrier = new WebSocketCarrier({
      WebSocket: this.webSocket,
      endpointUrl: url,
      peerIdentity: transportIdentity,
      features,
      authJson: normalizedAuthJson,
      requestedLink: this.scopeIsolatedRelay ? "scope_isolated_client_relay" : undefined,
      onFrame: (frame) => {
        if (generation !== this.serverConnectionGeneration) return;
        this.pendingInboundServerFrames.push(frame);
        this.notifyServerTransportWork();
        this.scheduleServerPump();
        // If the pump is already suspended in a core tick waiting for a chunk,
        // route the frame independently so the response can wake that tick.
        if (this.serverPumpRunning) {
          queueMicrotask(() => {
            if (!this.serverPumpRunning || this.pendingInboundServerFrames.length === 0) return;
            void this.routePendingInboundServerFrames().catch((error) =>
              this.handleServerTransportError(error, generation),
            );
          });
        }
      },
      // A server error that leaves the socket open (or precedes its close)
      // ends the attempt; a closed socket and the server's reconnect-later
      // signals arrive as the terminal error.
      onError: (error) => {
        if (
          isReconnectLaterWireError(error) ||
          error.code === "websocket_closed" ||
          error.code === "websocket_error" ||
          error.code === "websocket_silent" ||
          error.code === "core_busy"
        ) {
          return;
        }
        end(error);
      },
      onTerminal: end,
    });
    attempt = {
      id,
      generation,
      carrier,
      terminal,
      resolveTerminal,
      finished: false,
      outcome: null,
      transport: null,
      retirement: null,
      admission: null,
      socketDropped: false,
    };
    this.serverConnectionAttempt = attempt;
    this.serverCarrier = carrier;
    const current = () =>
      !this.closed &&
      generation === this.serverConnectionGeneration &&
      carrier === this.serverCarrier &&
      attempt === this.serverConnectionAttempt;
    const ready = Promise.race([
      carrier.ready(),
      terminal.then((error): never => {
        throw error;
      }),
    ]);
    void ready
      .then(async (negotiation) => {
        if (!current()) {
          carrier.close();
          return;
        }
        if (!this.trustedBackend) {
          await this.runWhenCoreIdle(() => {
            if (!current()) return;
            return this.installClientSessionClaims(
              policyClaimsForAdmittedWebSocket(normalizedAuthJson),
            );
          });
          if (!current()) {
            carrier.close();
            return;
          }
        }
        const admission = this.connectNegotiatedUpstream(negotiation).catch((error) => {
          throw contextualError("connecting the negotiated upstream transport", error);
        });
        attempt.admission = admission;
        const outcome = await Promise.race([
          admission.then((transport) => ({ type: "admitted" as const, transport })),
          terminal.then((error) => ({ type: "terminal" as const, error })),
        ]);
        // The attempt already ended and reported why.
        if (outcome.type === "terminal") return;
        attempt.admission = null;
        const transport = outcome.transport;
        if (!current()) {
          carrier.close();
          if (attempt.finished) await attempt.retirement;
          else await this.retirePeerTransport(transport);
          return;
        }
        attempt.transport = transport;
        this.serverTransport = transport;
        transport.setAuxiliaryTraceEnabled?.(this.auxiliaryTraceListeners.size > 0);
        this.watchAuxiliaryOutbound(transport, carrier, generation).catch((error) =>
          this.handleServerTransportError(error, generation),
        );
        const firstPump = this.pumpServerTransport();
        firstPump.catch((error) => this.handleServerTransportError(error, generation));
        this.pumpSubscriptions();
        this.pinUpstreamPrincipal(normalizedAuthJson);
        this.stepLink({ type: "admitted", attempt: id });
        // Waiters resume once the new link's first pump pass has run, or has
        // yielded to a core tick that other work holds.
        await Promise.race([
          firstPump.catch(() => undefined),
          new Promise((resolve) => setTimeout(resolve, 0)),
        ]);
        if (current()) this.settleLinkConnection(carrier);
      })
      .catch((error: unknown) => {
        // A handshake or admission that fails on this side cannot succeed by
        // retrying; a refusal from the server already ended the attempt.
        const failure = error instanceof Error ? error : new Error(errorMessage(error));
        this.endLinkAttempt(attempt, failure, { kind: "fatal", message: failure.message });
      });
  }

  private async connectNegotiatedUpstream(negotiation: WebSocketNegotiation): Promise<Transport> {
    const authority = negotiation.authority;
    const connectWithSession = this.db.connectUpstreamWithSession;
    // Without session context the link still takes what was negotiated: an
    // app with an encrypted text column refuses a link without
    // FEATURE_ENCRYPTED_TEXT_MERGE (SPEC 8 §8.1.1).
    if (!authority || !connectWithSession)
      return await this.db.connectUpstream(negotiation.features);
    const localEpoch = runtimeConnectionIncarnation();
    return await connectWithSession.call(
      this.db,
      negotiation.protocolVersion,
      negotiation.features,
      authority.node,
      authority.epoch,
      this.node,
      localEpoch,
    );
  }

  private nativeWireFeatures(): number {
    if (!this.db.wireFeatures) {
      throw new Error(
        "native runtime binding does not expose its wire feature mask; install the matching Jazz native runtime package",
      );
    }
    const features = this.db.wireFeatures();
    if (!Number.isSafeInteger(features) || features < 0 || features > 0xffff_ffff) {
      throw new Error(`native binding returned invalid wire feature mask ${features}`);
    }
    return features;
  }

  nativeUpstreamConfigured(): boolean {
    if (this !== this.ownerRuntime) return this.ownerRuntime.nativeUpstreamConfigured();
    // Configured authority remains configured during explicit disconnect;
    // serializable confirmation must wait for it rather than settle locally.
    return this.db.nativeConnectionStatus?.().configured === true;
  }

  async disconnect(options: { rejectWaiters?: boolean } = {}): Promise<void> {
    if (this !== this.ownerRuntime) return this.ownerRuntime.disconnect(options);
    if (this.db?.disconnectNativeUpstream) {
      this.db.disconnectNativeUpstream();
      this.linkChanged();
      return;
    }
    const transport = this.serverTransport;
    const attempt = this.serverConnectionAttempt;
    const attemptTransport = attempt?.transport;
    this.linkCloseReason = "server transport disconnected";
    this.stepLink({ type: "setOffline", offline: true });
    this.linkCloseReason = "server transport replaced";
    this.serverEndpointUrl = null;
    this.serverAuthJson = null;
    if (!this.serverReplacementRetirement) this.forgetServerTransportError();
    if (options.rejectWaiters ?? true) {
      this.resolveServerTransportErrorWaiters(new Error("server transport disconnected"));
    } else {
      this.clearServerTransportErrorWaiters();
    }
    this.resolveServerTransportWorkWaiters();
    this.serverTransport = null;
    const retirements: Promise<void>[] = [];
    if (attempt?.retirement) retirements.push(attempt.retirement);
    if (transport && transport !== attemptTransport) {
      retirements.push(Promise.resolve().then(() => this.retirePeerTransport(transport)));
    }
    this.linkChanged();
    await Promise.all(retirements);
  }

  updateAuth(authJson: string): Promise<void> | void {
    if (this !== this.ownerRuntime) return this.ownerRuntime.updateAuth(authJson);
    this.nativeAuthRefusalRenewable = false;
    if (this.db?.rejectAuthUpdate) return this.db.rejectAuthUpdate();
    const normalizedAuthJson = normalizeBackendWebSocketAuth(authJson);
    this.assertCredentialKeepsPrincipal(normalizedAuthJson);
    if (!this.serverEndpointUrl) return;
    this.serverAuthJson = normalizedAuthJson;
    // A live link is replaced so the server sees the new credential; a link
    // waiting for one connects with it.
    this.reportedConnecting = null;
    this.stepLink({ type: "credentialUpdated" });
  }

  /**
   * The upstream principal is fixed once the server admits a credential that
   * names one. A later credential, from a refresh or a reconnect, that names
   * another principal is refused (`identity_mismatch`): the store, and in a
   * browser worker every tab it serves, syncs as that principal, so a
   * credential for someone else would link its replica upstream as them
   * (#4476). A renewed credential for the same principal passes, and so does
   * one that names no principal (signing out to `{}`). A credential the
   * server refuses pins nothing.
   */
  assertCredentialKeepsPrincipal(authJson: string): void {
    if (this !== this.ownerRuntime)
      return this.ownerRuntime.assertCredentialKeepsPrincipal(authJson);
    if (!this.upstreamPrincipal) return;
    const normalizedAuthJson = normalizeBackendWebSocketAuth(authJson);
    if (!webSocketAuthNamesPrincipal(normalizedAuthJson)) return;
    let identity: Uint8Array | null;
    try {
      identity = peerIdentityForWebSocketAuth(normalizedAuthJson, this.peerIdentity);
    } catch {
      // It refuses a credential for another user than the store's account.
      identity = null;
    }
    if (!identity || !sameBytes(identity, this.upstreamPrincipal)) {
      throw identityMismatchError(
        "a credential refresh must keep the principal this store connects upstream as",
      );
    }
  }

  /** Pin the principal of a credential the server just admitted. */
  private pinUpstreamPrincipal(normalizedAuthJson: string): void {
    if (this.upstreamPrincipal || !webSocketAuthNamesPrincipal(normalizedAuthJson)) return;
    this.upstreamPrincipal = peerIdentityForWebSocketAuth(normalizedAuthJson, this.peerIdentity);
  }

  onAuthFailure(callback: (reason: string, message?: string) => void): void {
    if (this !== this.ownerRuntime) return this.ownerRuntime.onAuthFailure(callback);
    this.authFailureCallback = callback;
    // A native host's socket reports a refused credential as auth state, as
    // the web socket path does, so the app renews from it (#4248, #4296).
    this.db.onAuthRejected?.((reason) => {
      // The native host stops its link on a refused credential and reports
      // that as a terminal upstream failure. A credential the app renews
      // restarts it, so treat it as the web socket path does (#3923).
      this.nativeAuthRefusalRenewable = isRenewableAuthFailure(mapAuthReason(reason));
      this.nativeAuthRefused = true;
      if (endsVerificationWait(mapAuthReason(reason))) this.noteAuthRefused(reason);
      this.authFailureCallback?.(reason);
    });
  }

  /**
   * A native host reports a refused credential but not the admission after
   * it: once its link is connected again with no refusal, whatever refused
   * the credential holds no more, as the link machine's `live` says (#6049).
   */
  private noteNativeAuthRestored(): void {
    if (!this.nativeAuthRefused || this.closed) return;
    let admitted = false;
    try {
      const status = this.db?.nativeConnectionStatus?.();
      admitted = Boolean(status?.connected && !status.authRejected);
    } catch {
      return;
    }
    if (!admitted) return;
    this.nativeAuthRefused = false;
    this.noteAuthRestored();
    this.authRestoredCallback?.();
  }

  onAuthRestored(callback: () => void): void {
    if (this !== this.ownerRuntime) return this.ownerRuntime.onAuthRestored(callback);
    this.authRestoredCallback = callback;
  }

  onMutationError(
    callback: (event: MutationErrorEvent) => void,
    options?: MutationErrorListenerOptions,
  ): void {
    if (this !== this.ownerRuntime) return this.ownerRuntime.onMutationError(callback, options);
    this.mutationErrorCallback = callback;
    this.mutationErrorsIncludeHandled = options?.includeHandled === true;
    this.db.onMutationError((event) => this.deliverMutationError(event));
  }

  /**
   * A durable browser store's host reports `message` when writing the store
   * to its backing storage starts failing, and `null` once it works again.
   */
  onStorageFailure(callback: (message: string | null) => void): void {
    if (this !== this.ownerRuntime) return this.ownerRuntime.onStorageFailure(callback);
    this.db.onStorageFailure?.(callback);
  }

  /**
   * Observe the first upstream transport failure, and whether the client
   * keeps reconnecting through it. This has no fate semantics: it only wakes
   * remote waits and subscriptions that are active in this runtime.
   */
  onServerTransportError(callback: (error: Error, state: { retrying: boolean }) => void): void {
    if (this !== this.ownerRuntime) return this.ownerRuntime.onServerTransportError(callback);
    this.serverTransportErrorCallback = callback;
  }

  /**
   * The upstream failure remote waits fail on now, and whether the client
   * keeps reconnecting through it; null while there is none. A durable
   * worker relays this as state to the tabs attached to it.
   */
  upstreamFailure(): { error: Error; retrying: boolean } | null {
    if (this !== this.ownerRuntime) return this.ownerRuntime.upstreamFailure();
    const error = this.serverTransportError;
    return error ? { error, retrying: this.serverTransportErrorRetrying } : null;
  }

  /**
   * The server refused a credential that nothing renews, so the link will
   * not reconnect on its own: end the waits and remote subscriptions held
   * for a new credential, as a terminal failure does (#3923). A later
   * `updateAuth` reconnects as usual.
   */
  endCredentialWait(): void {
    if (this !== this.ownerRuntime) return this.ownerRuntime.endCredentialWait();
    // A native host reports its refusal before the upstream failure it ends in.
    this.nativeAuthRefusalRenewable = false;
    const error = this.serverTransportError;
    if (!error || !this.serverTransportErrorRetrying) return;
    this.serverTransportErrorAwaitsAuth = false;
    this.handleServerTransportError(error, this.serverConnectionGeneration, false);
  }

  /** Record a terminal error relayed from a durable browser-worker upstream. */
  reportRemoteServerTransportError(error: Error, retrying = false): void {
    if (this !== this.ownerRuntime)
      return this.ownerRuntime.reportRemoteServerTransportError(error, retrying);
    this.handleServerTransportError(error, this.serverConnectionGeneration, retrying);
  }

  /** Clear a terminal remote-peer error after its replacement transport is ready. */
  clearRemoteServerTransportError(): void {
    if (this !== this.ownerRuntime) return this.ownerRuntime.clearRemoteServerTransportError();
    // Armed waiters keep their channel for a later error: writes' Global
    // waits armed through an outage are still waiting for their settlement.
    if (!this.serverTransportError) return;
    this.forgetServerTransportError();
    this.linkChanged();
  }

  /**
   * The durable worker this client writes through reports that writing its
   * store failed (`message`), or works again (`null`). Meanwhile the worker
   * keeps the writes in memory and acknowledges none of them, so every
   * `local` wait rejects with code `storage` instead of waiting.
   */
  reportLocalStorageFailure(message: string | null): void {
    if (this !== this.ownerRuntime) return this.ownerRuntime.reportLocalStorageFailure(message);
    if (message === null) {
      this.localStorageFailure = null;
      return;
    }
    const error = Object.assign(new Error(message), { code: "storage" });
    this.localStorageFailure = error;
    for (const reject of this.localStorageFailureWaiters) reject(error);
    this.localStorageFailureWaiters.clear();
  }

  private waitForLocalStorageFailure(
    tier: string,
  ): { promise: Promise<never>; cancel: () => void } | null {
    if (tier !== "local" || !this.nonDurableClient) return null;
    if (this.localStorageFailure) {
      return { promise: Promise.reject(this.localStorageFailure), cancel: () => {} };
    }
    let reject!: (error: Error) => void;
    const promise = new Promise<never>((_, rejectWith) => {
      reject = rejectWith;
    });
    this.localStorageFailureWaiters.add(reject);
    return { promise, cancel: () => this.localStorageFailureWaiters.delete(reject) };
  }

  reportRemoteMutationError(event: MutationErrorEvent): void {
    if (this !== this.ownerRuntime) return this.ownerRuntime.reportRemoteMutationError(event);
    this.deliverMutationError(event);
  }

  /**
   * Wait until every write committed so far reaches `tier`. By default a
   * reported outage fails the wait; `throughOutage` keeps it pending until a
   * terminal failure, as a write's own Global wait does (#3923). `signal`
   * ends the wait with its reason; the writes are unaffected.
   *
   * `sync` makes it `waitForSync`: it waits for the writes of the session
   * `sync.writeContext` names (none: this runtime's own) and also fails with a rejection of theirs
   * that settled before the call and nothing reported yet. Without it, as
   * graceful shutdown waits, such earlier rejections are not this wait's.
   */
  async waitForPendingWrites(
    tier = "global",
    options: {
      throughOutage?: boolean;
      signal?: AbortSignal;
      sync?: { writeContext?: string | null };
    } = {},
  ): Promise<void> {
    if (this !== this.ownerRuntime) return this.ownerRuntime.waitForPendingWrites(tier, options);
    if (!this.db.waitForPendingWrites)
      throw new Error("Native runtime lacks graceful sync shutdown; rebuild its bindings");
    const { throughOutage = false, signal } = options;
    signal?.throwIfAborted();
    await this.flushLocalSettlements();
    this.throwServerTransportErrorForTier(tier, throughOutage);
    this.startServerPump();
    const failure = this.waitForServerTransportError(tier, throughOutage);
    // Whichever way this wait ends, stop the binding's wait with it: a
    // cancelled native read releases its core waiter.
    const stop = new AbortController();
    const aborted = new Promise<never>((_, reject) => {
      stop.signal.addEventListener("abort", () => reject(stop.signal.reason), { once: true });
    });
    aborted.catch(() => undefined);
    const cancelled = new Promise<void>((resolve) => {
      stop.signal.addEventListener("abort", () => resolve(), { once: true });
    });
    const forwardAbort = () => stop.abort(signal?.reason);
    signal?.addEventListener("abort", forwardAbort, { once: true });
    try {
      const { sync } = options;
      const native = !sync
        ? this.db.waitForPendingWrites(tier, cancelled)
        : this.db.waitForSync
          ? this.db.waitForSync(
              tier,
              this.trustedWriteIdentity(sessionFromWriteContext(sync.writeContext)) ?? null,
              cancelled,
            )
          : this.db.waitForPendingWrites(tier, cancelled, true);
      const wait = this.awaitNativeRead(
        Promise.resolve(native).then((result) => result ?? new Uint8Array()),
        undefined,
        stop.signal,
      );
      wait.catch(() => undefined);
      const races: Promise<unknown>[] = [wait, aborted];
      if (failure) races.push(failure.promise);
      await Promise.race(races);
    } finally {
      failure?.cancel();
      signal?.removeEventListener("abort", forwardAbort);
      stop.abort(new Error("waitForPendingWrites ended"));
    }
  }

  async flushLocalSettlements(): Promise<void> {
    if (this !== this.ownerRuntime) return this.ownerRuntime.flushLocalSettlements();
    if (this.pendingLocalSettlements.size > 0) {
      await Promise.all(this.pendingLocalSettlements);
    }
  }

  /** Observe worker durability work, including fire-and-forget mutations. */
  onLocalSettlementChange(listener: (pending: boolean) => void): () => void {
    if (this !== this.ownerRuntime) return this.ownerRuntime.onLocalSettlementChange(listener);
    this.localSettlementListeners.add(listener);
    listener(this.pendingLocalSettlements.size > 0);
    return () => this.localSettlementListeners.delete(listener);
  }

  private deliverMutationError(event: MutationErrorEvent): void {
    const transactionId = event.transaction.transactionId;
    if (this.deliveredMutationErrors.has(transactionId)) return;
    this.deliveredMutationErrors.add(transactionId);
    const claims = this.claimedWaits.get(transactionId);
    if (event.handled && claims) {
      // The binding counts it as handled since a wait started. That holds
      // only if one reports it: they may all have ended before (a timeout,
      // a lost worker), or still do.
      claims.missed = event;
      this.deliverMissedRejection(transactionId, claims);
      return;
    }
    this.claimedWaits.delete(transactionId);
    this.emitMutationError(event);
  }

  private emitMutationError(event: MutationErrorEvent): void {
    // A rejection a wait handled goes only to a callback that asked for it.
    if (event.handled && !this.mutationErrorsIncludeHandled) return;
    this.mutationErrorCallback?.(event);
  }

  private trackLocalSettlement(txId: TxId): void {
    if (this !== this.ownerRuntime) return this.ownerRuntime.trackLocalSettlement(txId);
    let settlement!: Promise<void>;
    // The follower itself is non-durable. Its `local` receipt is the durable
    // worker's acknowledgement, emitted after inbound persistence but before
    // separately scheduled cold downstream view assembly.
    // This is runtime bookkeeping, not application error handling. Leave
    // failures available for a real waiter or the mutation-error callback.
    settlement = this.waitForTransaction(txId, "local", { observeOnly: true })
      .catch(() => undefined)
      .finally(() => {
        this.pendingLocalSettlements.delete(settlement);
        if (this.pendingLocalSettlements.size === 0) {
          for (const listener of this.localSettlementListeners) listener(false);
        }
      });
    const wasEmpty = this.pendingLocalSettlements.size === 0;
    this.pendingLocalSettlements.add(settlement);
    if (wasEmpty) {
      for (const listener of this.localSettlementListeners) listener(true);
    }
  }

  private finishInsert(
    table: string,
    rowId: Uint8Array,
    values: InsertValues,
    write: Write,
  ): InsertResult {
    const txId = recordWrite(write, this.writes);
    if (this.nonDurableClient) this.trackLocalSettlement(txId);
    this.pumpSubscriptions();
    this.scheduleServerPump();
    this.notifyPeerTransportWork();
    const row = this.rowStateFromValues(table, rowId, values);
    return { id: row.id, values: row.values, kind: "committed", txId };
  }

  private finishMutation(write: Write): MutationResult {
    const txId = recordWrite(write, this.writes);
    if (this.nonDurableClient) this.trackLocalSettlement(txId);
    this.pumpSubscriptions();
    this.scheduleServerPump();
    this.notifyPeerTransportWork();
    return { kind: "committed", txId };
  }

  /** Refuse every mutation once a foreground lease begins clean handoff. */
  private assertMutationAdmission(operation: string): void {
    if (this.ownerRuntime.closed) {
      throw runtimeClosedError(`${operation} failed: native runtime is closed`);
    }
  }

  private rowStateFromValues(
    table: string,
    rowId: Uint8Array,
    values: Record<string, Value>,
  ): RowState {
    return writeRow(table, formatUuid(rowId), this.table(table).columns, values);
  }

  private async readPlainRows(
    query: NativeQueryInput,
    opts: unknown,
    session: RuntimeSession | undefined,
    pendingTx: PendingTx | undefined,
    leftOut?: ReadOutcome,
  ): Promise<Uint8Array> {
    const context = this.nativeReadContext(session, pendingTx);
    return this.readRowsForContextAsync(query, opts, context, pendingTx?.id, leftOut);
  }

  /**
   * Client runtimes consume server-scoped settled data locally. Only an
   * explicitly configured serving host may select the policy-enforcing entry
   * point, with a request session supplying its subject when present.
   */
  private readRowsForContext(
    query: NativeQueryInput,
    opts: unknown,
    context: NativeReadContext,
  ): Uint8Array {
    const result = this.db.all(
      query,
      { ...(opts as Record<string, unknown>), sync: true },
      undefined,
      this.nativeReadAuthor(context),
      this.nativeReadClaims(context),
    );
    if (typeof (result as Promise<unknown>).then === "function") {
      throw new Error("native read is asynchronous; use the asynchronous read boundary");
    }
    if (isPendingNativeRead(result)) {
      throw new Error("native read is pending; use the asynchronous read boundary");
    }
    return result as Uint8Array;
  }

  /** `outcome` is told the rows the read left out as undecryptable, and the
   * position a read of the past was answered at. */
  private async readRowsForContextAsync(
    query: NativeQueryInput,
    opts: unknown,
    context: NativeReadContext,
    openTransactionId?: OpenTransactionId,
    outcome?: ReadOutcome,
  ): Promise<Uint8Array> {
    const started = this.startRowsForContext(query, opts, context, openTransactionId);
    const bytes = await this.awaitNativeRead(started, (opts as { tier?: string }).tier);
    const read = await started;
    if (outcome && isPendingNativeRead(read)) {
      const unreadable = read.unreadable?.();
      outcome(
        unreadable ? (JSON.parse(unreadable) as UnreadableRow[]) : null,
        read.answeredAt?.() ?? null,
      );
    }
    return bytes;
  }

  private startRowsForContext(
    query: NativeQueryInput,
    opts: unknown,
    context: NativeReadContext,
    openTransactionId?: OpenTransactionId,
  ): NativeReadResult | Promise<NativeReadResult> {
    const author = this.nativeReadAuthor(context);
    return this.db.all(query, opts, openTransactionId, author, this.nativeReadClaims(context));
  }

  private nativeReadAuthor(context: NativeReadContext): Uint8Array | undefined {
    return context.kind === "session-authority" ? context.identity : undefined;
  }

  private nativeReadClaims(context: NativeReadContext): Record<string, unknown> | undefined {
    return context.kind === "session-authority" ? context.claims : undefined;
  }

  /**
   * Select the one native read context once, before lowering any surface.
   * `SYSTEM_READ_SESSION` only becomes backend authority after the adapter has
   * opened a trusted backend; its marker is never serialized to Rust. A
   * transaction keeps its begin-bound public session when the caller omits a
   * session on a later read.
   */
  private nativeReadContext(
    session: RuntimeSession | null | undefined,
    pendingTx?: PendingTx,
  ): NativeReadContext {
    if (this.trustedBackend && (session?.backendAuthority || (!session && !pendingTx?.identity))) {
      return { kind: "backend-authority" };
    }
    if (this.readAuthorizationHost === "trusted-serving") {
      return {
        kind: "session-authority",
        identity: pendingTx?.identity ?? session?.identity ?? this.peerIdentity,
        claims: pendingTx?.requestSession?.claims ?? session?.claims,
      };
    }
    return { kind: "client-local" };
  }

  private subscribeForContext(
    query: NativeQueryInput,
    opts: unknown,
    context: NativeReadContext,
  ):
    | ReadableStream<unknown>
    | Subscription
    | PendingNativeOperation<ReadableStream<unknown> | Subscription> {
    if (!this.db.subscribe) throw new Error("Native runtime does not support subscriptions");
    const author = context.kind === "session-authority" ? context.identity : undefined;
    return this.db.subscribe(query, opts, author, this.nativeReadClaims(context));
  }

  /** Drive the binding-owned coverage and hydration operation while the
   * existing peer pump delivers whatever remote state it is waiting for. */
  private async awaitNativeRead(
    started: NativeReadResult | Promise<NativeReadResult>,
    tier?: string,
    signal?: AbortSignal,
  ): Promise<Uint8Array> {
    const result = await started;
    if (!isPendingNativeRead(result)) return result;
    const owner = this.ownerRuntime;
    let wake: (() => void) | undefined;
    // Closing the runtime cancels the read and ends its wait at once.
    const cancel = () => {
      result.cancel();
      wake?.();
    };
    const onAbort = () => wake?.();
    owner.pendingNativeReadCancels.add(cancel);
    signal?.addEventListener("abort", onAbort);
    let idleMs = 0;
    try {
      for (;;) {
        if (this.closed || owner.closed)
          throw new Error("native read was cancelled by runtime shutdown");
        signal?.throwIfAborted();
        if (tier) this.throwServerTransportErrorForTier(tier);
        // A tick this poll asks for (to send what the read still owes) is
        // started below; it is not news that wakes the read again, whether
        // the binding calls back during the poll or on a later turn.
        const bytes = owner.pollPendingRead(result);
        if (bytes !== null) return bytes;
        // Keep polling while a core pass waits for large-value chunks: the
        // read itself may be what lets that pass resume.
        this.startServerPump();
        if (tier) this.throwServerTransportErrorForTier(tier);
        // Park until the core can have made progress: a server frame, or a
        // tick the native core asked for (peer frames, chunk requests, a
        // local write). The timer is only a fallback for progress nothing
        // announces; it backs off so an idle read costs a few polls a second
        // instead of a busy loop.
        const transportError = tier ? this.waitForServerTransportError(tier) : null;
        let timer: ReturnType<typeof setTimeout> | undefined;
        const woke = await new Promise<"work" | "idle">((resolve) => {
          wake = () => resolve("work");
          owner.pendingReadWakes.add(wake);
          transportError?.promise.catch(() => resolve("work"));
          timer = setTimeout(() => resolve("idle"), idleMs);
        });
        if (wake) owner.pendingReadWakes.delete(wake);
        wake = undefined;
        clearTimeout(timer);
        transportError?.cancel();
        idleMs = woke === "work" ? 0 : Math.min(PENDING_READ_MAX_IDLE_MS, Math.max(1, idleMs * 2));
        // Give the host a turn before polling again, so a run of wakes can
        // never starve socket and storage events.
        if (woke === "work" && !this.closed && !owner.closed) await hostTurn();
      }
    } finally {
      signal?.removeEventListener("abort", onAbort);
      owner.pendingNativeReadCancels.delete(cancel);
      cancel();
      // A suspended read may have held the owner while queued commands
      // yielded. Resume those commands even without a network pump.
      this.ownerRuntime.scheduleCoreTick();
    }
  }

  /**
   * A write with a session is that session's: the authority checks it as the
   * session over a backend link, or as the link's own identity otherwise. A
   * client's own session is the runtime itself, so it writes as the runtime.
   * A trusted-serving host writes as its peer when no session is given.
   */
  private trustedWriteIdentity(session: RuntimeSession | null | undefined): Uint8Array | undefined {
    const serving = this.readAuthorizationHost === "trusted-serving";
    if (!session) return serving && !this.trustedBackend ? this.peerIdentity : undefined;
    const own = !this.trustedBackend && !serving && sameBytes(session.identity, this.peerIdentity);
    return own ? undefined : session.identity;
  }

  /** External provenance is accepted only by the explicit backend runtime;
   * ordinary/session callers continue through their normal identity path. */
  private backendAttribution(writeContext?: string | null): Uint8Array | undefined {
    if (!this.trustedBackend || !writeContext) return undefined;
    let attribution: unknown;
    try {
      attribution = (JSON.parse(writeContext) as { attribution?: unknown }).attribution;
    } catch {
      return undefined;
    }
    if (attribution === undefined) return undefined;
    if (typeof attribution !== "string") {
      throw new Error("backend attribution must be a canonical author subject string");
    }
    const author = parseCanonicalAuthorSubject(attribution);
    if (!author) {
      throw new Error("backend attribution must be a canonical author subject string");
    }
    // Parse the whole context so reserved provenance requires its exact
    // verified-session capability; backend authority alone does not admit it.
    const session = sessionFromWriteContext(writeContext);
    if (!session) throw new Error("backend attribution requires a valid author");
    return session.identity;
  }

  private awaitNativeOperation<T>(
    pending: PendingNativeOperation<T>,
    signal?: AbortSignal,
  ): T | Promise<T> {
    let wakeVersion = 0;
    let resume: (() => void) | undefined;
    let cancelled = false;
    let progressError: unknown;
    const wake = () => {
      wakeVersion += 1;
      resume?.();
    };
    const cancel = () => {
      cancelled = true;
      pending.cancel();
      wake();
    };
    this.pendingNativeAdmissionCancels.add(cancel);
    signal?.addEventListener("abort", cancel, { once: true });
    const cleanup = () => {
      this.pendingNativeAdmissionCancels.delete(cancel);
      signal?.removeEventListener("abort", cancel);
      pending.cancel();
    };
    const advance = (): T | Promise<T> => {
      for (;;) {
        if (this.closed || cancelled || signal?.aborted)
          throw new Error("native operation was cancelled");
        if (progressError) throw progressError;
        const observed = wakeVersion;
        const result = pending.poll();
        if (result !== null && result !== undefined) return result;
        // A pending operation can own the core. Transport must run alongside
        // its woken continuation, never become a prerequisite for polling it.
        void this.pumpServerTransport().catch((error) => {
          progressError = error;
          wake();
        });
        if (wakeVersion !== observed) continue;
        return new Promise<void>((resolve) => {
          resume = resolve;
          if (wakeVersion !== observed) resolve();
        }).then(() => {
          resume = undefined;
          return advance();
        });
      }
    };
    try {
      pending.setWake(wake);
      const result = advance();
      if (result instanceof Promise) return result.finally(cleanup);
      cleanup();
      return result;
    } catch (error) {
      cleanup();
      throw error;
    }
  }

  private clientSessionClaimsKey: string | undefined;

  private installClientSessionClaims(claims: Record<string, unknown>): void | Promise<void> {
    const key = canonicalJson(claims);
    if (key === this.clientSessionClaimsKey) return;
    const installed = this.db.setSessionClaims?.(claims);
    if (installed instanceof Promise)
      return installed.then(() => {
        this.clientSessionClaimsKey = key;
      });
    this.clientSessionClaimsKey = key;
  }

  private ensureClientSessionClaims(session: RuntimeSession | null): void | Promise<void> {
    if (this.closed || this.ownerRuntime.closed)
      throw runtimeClosedError("Native runtime is closed");
    if (!session || session.backendAuthority || this.readAuthorizationHost === "trusted-serving")
      return;
    if (canonicalJson(session.claims) === this.clientSessionClaimsKey) return;
    // Installing correlation claims mutates native state; wait for any active
    // core operation without reintroducing query preparation in TypeScript.
    const install = () => {
      if (this.closed || this.ownerRuntime.closed)
        throw runtimeClosedError("Native runtime is closed");
      return this.installClientSessionClaims(session.claims);
    };
    return this.ownerRuntime.coreOperation ? this.runWhenCoreIdle(install) : install();
  }
  /**
   * A strict remote query cannot materialize its local snapshot before an
   * in-flight server handshake has either admitted its authority transport or
   * failed. Relation-IR reads share this gate with other prepared reads.
   */
  private async waitForStrictRemoteQueryTransport(tier: string | null | undefined): Promise<void> {
    if (tier !== "remote") return;
    const endpoint = this.serverEndpointUrl;
    const identityAuthJson = this.serverAuthJson ?? "{}";
    const identity = peerIdentityForWebSocketAuth(identityAuthJson, this.peerIdentity);
    // `connect()` starts its WebSocket handshake before it can admit the
    // native transport. A strict remote read begun in that interval must
    // await the in-flight connection instead of falling through to a local
    // materialization merely because the transport has not been installed yet.
    while (!this.hasUpstream()) {
      // A published outage rejects the read even while reconnects continue.
      this.throwServerTransportErrorForTier("global");
      const pendingConnection = this.serverCarrierPromise;
      if (!pendingConnection) return;
      const attempt = this.serverConnectionAttempt;
      const connectionOutcome = pendingConnection.then(
        () => null,
        (error: unknown) => (error instanceof Error ? error : new Error(errorMessage(error))),
      );
      const outage = this.waitForServerTransportError("global");
      const outageOutcome = outage?.promise.catch((error: unknown) =>
        error instanceof Error ? error : new Error(errorMessage(error)),
      );
      let terminal: Error | null;
      try {
        terminal = await Promise.race([
          connectionOutcome,
          ...(attempt?.carrier === this.serverCarrier ? [attempt.terminal] : []),
          ...(outageOutcome ? [outageOutcome] : []),
        ]);
      } finally {
        outage?.cancel();
      }
      if (this.closed) return;
      const activeEndpoint = this.serverEndpointUrl;
      const activeAuthJson = this.serverAuthJson ?? "{}";
      if (
        this.serverCarrierPromise &&
        (activeEndpoint !== endpoint ||
          !bytesEqual(identity, peerIdentityForWebSocketAuth(activeAuthJson, this.peerIdentity)))
      )
        throw new Error("server transport scope changed while waiting for remote query");
      if (terminal) {
        if (
          (terminal.message === "server transport replaced" ||
            terminal.message === "server transport disconnected") &&
          this.serverCarrierPromise !== null
        ) {
          continue;
        }
        // A first attempt the server is not ready for yet is retried; the
        // read follows it like any other first attempt. So does one whose
        // socket dropped before the server said anything, as a process frozen
        // while connecting sees at its thaw: the link retries it at once. A
        // published outage rejects the read at the top of the loop; a stop
        // or a refused credential settles the pending connection.
        const phase = this.linkStatus?.phase;
        if (
          this.serverCarrierPromise !== null &&
          (phase === "connecting" || (phase === "backoff" && attempt?.socketDropped))
        ) {
          continue;
        }
        throw terminal;
      }
    }
  }

  /** Apply every worker frame already admitted before `all` creates its fresh
   * coverage attachment. A queued receipt from an older usage site therefore
   * cannot satisfy the new binding-owned read operation. */
  private async processPendingPeerActivityBeforeRead(): Promise<void> {
    if (!this.nonDurableClient) return;
    while (
      !this.closed &&
      this.peerTransportProcessedActivityEpoch < this.peerTransportActivityEpoch
    ) {
      await this.progressPeerTransport();
    }
  }

  private attachLocalReadCoverageInBackground(
    tier: string | null | undefined,
    query: NativeQueryInput,
    session: RuntimeSession | null,
  ): void {
    if (tier != null && tier !== "local-first") return;
    if (this.nonDurableClient || !this.serverTransport) return;

    const refresh = async () => {
      await this.serverCarrierPromise;
      if (this.closed || this.ownerRuntime.closed) return;
      await this.waitForStrictRemoteQueryTransport("remote");
      if (this.closed || this.ownerRuntime.closed) return;
      await this.readRowsForContextAsync(
        query,
        readOptions("remote", false),
        this.nativeReadContext(session),
      );
    };

    // Best effort: the foreground read has already answered. Only the carrier
    // and the pump decide that the server transport has failed; a refresh
    // failure (a coverage timeout, a rejected read) must never become the
    // terminal transport error, or the next real drop is not retried (#3692).
    void refresh().catch(() => undefined);
  }

  /**
   * `publishedKey` is the composite key the account published, for a
   * composite token: the runtime has no registry, so the backend passes the
   * key it fetched from the core.
   */
  admitLocalFirstSession(
    session: Session,
    token: string,
    appId: string,
    publishedKey?: Uint8Array,
  ): void {
    if (
      !this.trustedBackend ||
      session.issuer !== LOCAL_FIRST_JWT_ISSUER ||
      !session.account_id ||
      !isTrustedReservedSession(session, trustedReservedSessionToken(session))
    ) {
      throw new Error("Device account native admission requires a verified account session");
    }
    if (!this.db.admitLocalFirstSession)
      throw new Error("Native runtime lacks device account session admission");
    const author = new Utf8Decoder().decode(authorBytesForSession(session));
    if (publishedKey) this.db.admitLocalFirstSession(token, appId, author, null, publishedKey);
    else this.db.admitLocalFirstSession(token, appId, author);
  }
  private applySessionClaims(session: RuntimeSession | null | undefined): void {
    // Client runtimes only evaluate their already-settled local replica. They
    // never select the policy-enforcing native entry points, so there is no
    // reason to serialize a session subject into the public native ABI here.
    // In particular, local-first and anonymous subjects are admitted by the
    // first-party TypeScript flow, while raw native identity ingress must keep
    // rejecting their reserved issuers. Claims are required only by the
    // explicitly selected trusted-serving host, where every identity call is
    // part of that serving boundary.
    if (
      !session ||
      session.backendAuthority ||
      this.readAuthorizationHost !== "trusted-serving" ||
      !this.db.setIdentityClaims
    ) {
      return;
    }
    this.db.setIdentityClaims(session.identity, session.claims);
  }

  private table(table: string): {
    columns: ColumnDescriptor[];
    policies?: TablePolicies;
  } {
    const definition = this.schema[table];
    if (!definition) throw new Error(`unknown table ${table}`);
    return definition;
  }

  private currentTx(
    writeContext: string | null | undefined,
    operation: "Insert" | "Restore" | "Update" | "Upsert" | "Delete",
  ): PendingTx | undefined {
    const id = txIdFromContext(writeContext);
    if (!id) return undefined;
    const pending = this.pendingTxs.get(id);
    if (pending) return pending;
    throw new Error(`${operation} failed: WriteError("${txStateMessage(id, this.completedTxs)}")`);
  }

  private assertTransactionWriteIdentity(
    pending: PendingTx,
    identity: Uint8Array | undefined,
  ): void {
    if (pending.kind === "serializable") {
      if (pending.identity && (!identity || !sameBytes(pending.identity, identity))) {
        throw new Error("Native runtime serializable transaction cannot mix write identities");
      }
      return;
    }
    if (pending.identity && (!identity || !sameBytes(pending.identity, identity))) {
      throw new Error("Native runtime mergeable transaction cannot mix write identities");
    }
    if (identity && !pending.identity) {
      throw new Error("Native runtime mergeable transaction cannot mix write identities");
    }
  }

  private assertTransactionAttribution(
    pending: PendingTx,
    attribution: Uint8Array | undefined,
  ): void {
    if (!pending.attribution && !attribution) return;
    if (!pending.attribution) {
      throw new Error("Native runtime transaction was opened without backend attribution");
    }
    if (!attribution || !sameBytes(pending.attribution, attribution)) {
      throw new Error(
        "Native runtime backend-attributed transaction requires its original provenance subject",
      );
    }
  }

  private pumpSubscriptions(): void {
    this.drainSubscriptionPool();
    for (const [handle, subscription] of this.subscriptions) {
      if (subscription.poolId !== undefined) continue;
      this.startSubscriptionReader(handle, subscription);
    }
  }

  private nativeSubscriptionPool(): SubscriptionPool | null {
    if (this.subscriptionPool === undefined) {
      this.subscriptionPool = this.db.createSubscriptionPool?.() ?? null;
    }
    return this.subscriptionPool;
  }

  /**
   * Read every pooled subscription in one native call. Events are applied in
   * order per subscription; a drain requested while one is applying events
   * (a callback that writes) runs after it, so no subscription sees a later
   * batch before an earlier one finishes.
   */
  private drainSubscriptionPool(): void {
    const pool = this.subscriptionPool;
    if (!pool || this.pooledSubscriptions.size === 0) return;
    if (this.drainingSubscriptionPool) {
      this.subscriptionPoolDirty = true;
      return;
    }
    this.drainingSubscriptionPool = true;
    try {
      do {
        this.subscriptionPoolDirty = false;
        for (const batch of pool.drain()) this.applyPooledBatch(batch);
      } while (this.subscriptionPoolDirty && !this.closed);
    } finally {
      this.drainingSubscriptionPool = false;
    }
  }

  private applyPooledBatch(batch: SubscriptionPoolBatch): void {
    const handle = this.pooledSubscriptions.get(batch.id);
    if (handle === undefined) return;
    const subscription = this.subscriptions.get(handle);
    const isActive = () =>
      subscription !== undefined &&
      !subscription.cancelled &&
      this.subscriptions.get(handle) === subscription;
    if (!subscription || !isActive()) {
      this.pooledSubscriptions.delete(batch.id);
      return;
    }
    for (const event of batch.events) {
      if (!isActive()) break;
      try {
        this.applySubscriptionChunk(handle, subscription, event);
      } catch (error) {
        this.failSubscription(
          subscription,
          error instanceof Error ? error : new Error(String(error)),
        );
      }
    }
    if (batch.error) {
      this.pooledSubscriptions.delete(batch.id);
      if (!this.closed && isActive()) {
        const error = new Error(batch.error.message) as Error & { code?: string };
        error.code = batch.error.code;
        this.failSubscription(subscription, error);
      }
    }
    if (!isActive()) this.pooledSubscriptions.delete(batch.id);
  }

  private withPermissionAdviceTimeout(
    start: () => NativePermissionAdviceResult,
  ): Promise<PermissionAdvice> {
    if (this !== this.ownerRuntime) return this.ownerRuntime.withPermissionAdviceTimeout(start);
    if (
      this.closed ||
      ((!this.serverTransport || !this.serverCarrier) && !this.nativeUpstreamConfigured())
    ) {
      return Promise.resolve("unknown");
    }
    const started = start();
    const request: NativePermissionAdviceRequest = isPendingNativePermissionAdvice(started)
      ? {
          promise: this.awaitNativePermissionAdvice(started),
          cancel: () => started.cancel(),
        }
      : typeof started === "string"
        ? {
            promise: Promise.resolve(
              started === "allowed" || started === "denied" || started === "unknown"
                ? started
                : "unknown",
            ),
            cancel: () => {},
          }
        : started;
    return new Promise((resolve) => {
      let settled = false;
      const finish = (advice: PermissionAdvice) => {
        if (settled) return;
        settled = true;
        clearTimeout(timeout);
        resolve(advice);
      };
      const timeout = setTimeout(() => {
        request.cancel();
        finish("unknown");
      }, 2_000);
      request.promise.then(finish, () => finish("unknown"));
    });
  }

  /**
   * Keep a permission request's cancel-safe core future on its owning JS
   * thread, allowing the normal peer pump to deliver its authority receipt
   * between polls.  A missing or malformed native result fails closed.
   */
  private async awaitNativePermissionAdvice(
    pending: PendingNativePermissionAdvice,
  ): Promise<PermissionAdvice> {
    for (;;) {
      if (this.closed) {
        pending.cancel();
        return "unknown";
      }
      const advice = pending.poll();
      if (advice !== null) {
        return advice === "allowed" || advice === "denied" || advice === "unknown"
          ? advice
          : "unknown";
      }
      await this.pumpServerTransport();
      await sleep(0);
    }
  }

  private clearCoreDeadline(): void {
    if (this.coreDeadlineTimer !== undefined) clearTimeout(this.coreDeadlineTimer);
    this.coreDeadlineTimer = undefined;
    this.coreDeadlineAt = undefined;
  }

  private scheduleCoreWake(urgency: CoreTickWake): void {
    if (!this.coreProgressAllowed()) return;
    if (urgency === "after-current-turn") {
      // A microtask would set `coreTickAgain` while a core tick is still
      // running, recursively entering the next tick before the browser can
      // deliver newly-produced frames. Cold subscriber hydration must yield
      // to the host task queue so inbound commits/fates get a fair turn.
      setTimeout(() => this.scheduleCoreWake("immediate"), 0);
      return;
    }
    if (urgency.startsWith("after:")) {
      const delayMs = Number(urgency.slice("after:".length));
      if (!Number.isSafeInteger(delayMs) || delayMs < 0) return;
      // A protocol admission deadline is not a deferred microtask. Keep the
      // host event loop live and only wake the thread-affine core after the
      // promised window has elapsed.
      const deadline = performance.now() + delayMs;
      if (this.coreDeadlineAt !== undefined && this.coreDeadlineAt <= deadline) return;
      this.clearCoreDeadline();
      this.coreDeadlineAt = deadline;
      this.coreDeadlineTimer = setTimeout(() => {
        this.coreDeadlineTimer = undefined;
        this.coreDeadlineAt = undefined;
        // A passed deadline can settle a pending read.
        this.ownerRuntime.nativeWorkSinceTick = true;
        // This tick services every connection. Still-live later obligations
        // re-arm their remaining deadline through the same earliest timer.
        this.scheduleCoreWake("immediate");
      }, delayMs);
      return;
    }
    this.notifyPeerTransportWork();
    if (urgency === "immediate") {
      this.scheduleCoreTick();
      return;
    }
    queueMicrotask(() => {
      this.scheduleCoreTick();
    });
  }

  private scheduleCoreTick(): void {
    if (!this.coreProgressAllowed()) return;
    if (this.coreOperation) {
      this.coreTickAgain = true;
      return;
    }
    if (this.coreTickScheduled) return;
    this.coreTickScheduled = true;
    queueMicrotask(() => {
      this.coreTickScheduled = false;
      if (!this.coreProgressAllowed()) return;
      if (this.coreOperation) {
        this.coreTickAgain = true;
        return;
      }
      void this.runCoreTick().catch((error) => {
        // Native revocation can retire a foreground after its wake crossed
        // into the JS queue. Native liveness distinguishes that stale wake
        // from a still-live scope with an actual transport/core failure.
        try {
          if (this.db.isNativeForegroundClosed?.()) return;
        } catch (livenessError) {
          reportAsyncRuntimeError(livenessError);
          return;
        }
        // A core failure belongs to no single connection: whichever one is
        // current when it happens (or is being reestablished) publishes it.
        if (this.serverTransport !== null || this.serverEndpointUrl !== null) {
          this.handleServerTransportError(error);
        } else {
          reportAsyncRuntimeError(error);
        }
      });
    });
  }

  private runCoreTick(): Promise<void> {
    if (!this.coreProgressAllowed()) return Promise.resolve();
    const operation = this.coreOperation;
    if (operation) {
      this.coreTickAgain = true;
      // Admission completion is not an evaluator pass. Explicit progress
      // waiters must join a real tick before marking ingress as processed.
      return operation.kind === "tick"
        ? operation.completion
        : operation.completion.then(() => this.runCoreTick());
    }
    let resolve!: () => void;
    let reject!: (error: unknown) => void;
    const completion = new Promise<void>((onResolve, onReject) => {
      resolve = onResolve;
      reject = onReject;
    });
    this.coreOperation = { kind: "tick", completion };
    void this.driveCoreTicks().then(resolve, reject);
    return completion;
  }

  /**
   * Write the slow-query report due now with `console.warn`: each line is a
   * query shape that held the database for at least the threshold, with its
   * plan and the index that would likely make it fast. With the `"summary"`
   * console detail, the plan and SQL go to `console.debug` instead.
   */
  private reportSlowQueries(): void {
    const owner = this.ownerRuntime;
    for (const line of this.db.takeSlowQueryReport?.(owner.slowQueryApp) ?? []) {
      if (owner.slowQueryConsoleDetail !== "summary") {
        console.warn(`[jazz] ${line}`);
        continue;
      }
      const summary = slowQuerySummary(line);
      if (summary === line) {
        console.warn(`[jazz] ${line}`);
        continue;
      }
      console.warn(`[jazz] ${summary}. Plan and SQL are logged at the debug ("Verbose") level.`);
      console.debug(`[jazz] ${line}`);
    }
  }

  private async driveCoreTicks(): Promise<void> {
    let yielded = false;
    try {
      for (let round = 0; ; round += 1) {
        this.coreTickAgain = false;
        const owner = this.ownerRuntime;
        const nativeWork = owner.nativeWorkSinceTick;
        owner.nativeWorkSinceTick = false;
        try {
          await this.db.tick();
        } catch (error) {
          // Client stores have no chunk store, whose failed I/O a later tick
          // retries, so no client tick error is retryable by design. The rest
          // (core failures, and local storage errors such as a full disk or
          // OPFS quota after the tick consumed its input) are treated as
          // terminal.
          throw new CoreTickFailedError(error);
        }
        this.ownerRuntime.noteNativeAuthRestored();
        // Commits and the server's verdicts change the pending count.
        this.syncStatusPublisher.changed();
        this.reportSlowQueries();
        this.pumpSubscriptions();
        // A server pass drains the output of the tick it is already awaiting.
        if (!this.serverPumpRunning) this.scheduleServerPump();
        this.notifyPeerTransportWork(false, true);
        if (nativeWork) this.wakePendingReads();
        if (!this.coreProgressAllowed() || !this.coreTickAgain) break;
        if (round + 1 >= MAX_CORE_TICKS_PER_TURN) {
          yielded = true;
          break;
        }
      }
    } finally {
      this.drainTransportRetirements();
      this.coreOperation = null;
    }
    if (yielded && this.coreProgressAllowed()) {
      setTimeout(() => this.scheduleCoreTick(), 0);
    }
  }

  private drainTransportRetirements(): void {
    const retirements = [...this.pendingTransportRetirements];
    this.pendingTransportRetirements.clear();
    for (const [transport, waiters] of retirements) {
      try {
        transport.close();
        for (const waiter of waiters) waiter.resolve();
      } catch (error) {
        for (const waiter of waiters) waiter.reject(error);
      }
    }
  }

  private startSubscriptionReader(handle: number, subscription: SubscriptionState): void {
    const source = subscription.source;
    if (subscription.cancelled || subscription.reading || !subscription.callback || !source) return;
    if (subscription.poolId !== undefined) {
      this.drainSubscriptionPool();
      return;
    }
    // A native subscription with a callback joins the pool: from then on
    // one drain per pump reads it with every other pooled subscription.
    const pool = source.joinPool ? this.nativeSubscriptionPool() : null;
    if (pool && source.joinPool) {
      const id = source.joinPool(pool);
      subscription.poolId = id;
      this.pooledSubscriptions.set(id, handle);
      this.drainSubscriptionPool();
      return;
    }
    subscription.reading = true;
    this.readSubscription(handle, subscription, source);
  }

  private readSubscription(
    handle: number,
    subscription: SubscriptionState,
    source: SubscriptionSource,
  ): void {
    const isActive = () =>
      !subscription.cancelled && this.subscriptions.get(handle) === subscription;
    const finish = () => {
      subscription.reading = false;
    };
    const fail = (error: unknown) => {
      if (!this.closed && isActive()) {
        this.failSubscription(
          subscription,
          error instanceof Error ? error : new Error(String(error)),
        );
      }
      finish();
    };
    const consume = (next: SubscriptionSourceRead): boolean => {
      if (next.type === "closed" || !isActive()) {
        if (next.type === "closed") this.terminateSubscription(handle, subscription);
        finish();
        return false;
      }
      if (next.type === "pending") {
        void this.pumpServerTransport()
          .then(() => sleep(Math.max(0, next.retryAfterMs)))
          .then(advance)
          .catch(fail);
        return false;
      }
      for (const event of next.events) {
        if (!isActive()) {
          finish();
          return false;
        }
        try {
          this.applySubscriptionChunk(handle, subscription, event);
        } catch (error) {
          this.failSubscription(
            subscription,
            error instanceof Error ? error : new Error(String(error)),
          );
        }
      }
      // Native pull sources use an empty batch to yield until the next core
      // wake. Web streams remain suspended inside their next `read()`.
      if (next.events.length === 0 || !isActive()) {
        finish();
        return false;
      }
      return true;
    };
    const advance = () => {
      while (isActive()) {
        let next: SubscriptionSourceRead | undefined;
        try {
          next = source.pull((resolved) => {
            if (consume(resolved)) advance();
          }, fail);
        } catch (error) {
          fail(error);
          return;
        }
        if (next === undefined) return;
        if (!consume(next)) return;
      }
      finish();
    };
    advance();
  }

  private applySubscriptionChunk(
    handle: number,
    subscription: SubscriptionState,
    value: unknown,
  ): void {
    const chunk = normalizeSubscriptionChunk(value);
    if (chunk.type === "closed") {
      this.terminateSubscription(handle, subscription);
      return;
    }
    if (chunk.type === "rejected") {
      if (chunk.reason.type === "ShapeRegistrationPendingCatalogueAdmission") return;
      this.failSubscription(subscription, subscriptionRejectionError(chunk.reason));
      return;
    }
    const delta = decodeSubscriptionDelta(
      chunk.delta,
      this.schema,
      chunk.reset === true,
      subscription.outputColumns,
      chunk.coalesced === true,
    );
    delta.terminalOperations = decodeRuntimeTerminalOperations(
      chunk.terminalOperations,
      subscription.outputColumns?.rootColumns,
    );
    if (chunk.unreadable !== undefined) {
      delta.unreadable = JSON.parse(chunk.unreadable) as UnreadableRow[];
    }
    subscription.callback?.(delta);
  }

  private scheduleServerPump(): void {
    if (this.closed || !this.serverTransport) return;
    if (this.serverPumpRunning) {
      this.serverPumpAgain = true;
      return;
    }
    if (this.serverPumpScheduled) return;
    this.serverPumpScheduled = true;
    queueMicrotask(() => {
      this.serverPumpScheduled = false;
      if (this.closed) return;
      this.startServerPump();
    });
  }

  /** Run a pump without awaiting it. A failure becomes the connection's
   * terminal error rather than an unhandled rejection that crashes Node. */
  private startServerPump(): void {
    const generation = this.serverConnectionGeneration;
    void this.pumpServerTransport().catch((error) =>
      this.handleServerTransportError(error, generation),
    );
  }

  private notifyPeerTransportWork(requiresDistinctPass = false, passCompleted = false): void {
    for (const listener of this.peerTransportWorkListeners) {
      listener(requiresDistinctPass, passCompleted);
    }
  }

  private hasUpstream(): boolean {
    return this.serverTransport != null || this.peerUpstreamAttached;
  }

  private async pumpServerTransport(): Promise<void> {
    const transport = this.serverTransport;
    const carrier = this.serverCarrier;
    const generation = this.serverConnectionGeneration;
    if (this.closed || !transport || !carrier) return;
    if (this.serverPumpRunning) {
      this.serverPumpAgain = true;
      return;
    }
    this.serverPumpRunning = true;
    try {
      let processedInbound =
        this.pendingInboundServerFrames.length > 0
          ? await this.routePendingInboundServerFrames()
          : false;
      processedInbound ||= this.serverInboundProcessed;
      this.serverInboundProcessed = false;
      for (let round = 0; round < 32; round += 1) {
        await this.runCoreTick();
        this.flushAuxiliaryOutbound(transport, carrier, generation);
        if (processedInbound || this.serverInboundProcessed) {
          // Frame arrival wakes waiters promptly, but the observable write or
          // coverage state changes only after the evaluator consumes it.
          // Publish that second edge so waiters re-read settled state.
          processedInbound = false;
          this.serverInboundProcessed = false;
          this.notifyServerTransportWork();
          // A frame can be routed by the auxiliary path while the waiter is
          // still consuming the arrival edge. Publish once more after those
          // promise continuations have had a chance to re-arm.
          queueMicrotask(() => this.notifyServerTransportWork());
        }
        if (
          this.closed ||
          generation !== this.serverConnectionGeneration ||
          transport !== this.serverTransport ||
          carrier !== this.serverCarrier
        ) {
          return;
        }
        if (this.stopRefusedUpstream(transport)) return;
        const frames = normalizeTransportFrames(transport.recvWireFrames());
        if (frames.length > 0) {
          this.sendServerFrames(frames, carrier, generation);
        }
        this.pumpSubscriptions();
        if (frames.length === 0) {
          return;
        }
      }
      // Give the host a turn before continuing a burst that filled every round.
      this.serverPumpAgain = true;
      await sleep(0);
    } finally {
      this.serverPumpRunning = false;
      if (this.serverPumpAgain) {
        this.serverPumpAgain = false;
        this.scheduleServerPump();
      }
    }
  }

  /**
   * Stop the link when the core dropped `transport` on its own: nothing
   * syncs over it, and a retry would be refused the same way (a server whose
   * authority changed). Waits for the server fail with the refusal, and the
   * link stays stopped until an explicit reconnect.
   */
  private stopRefusedUpstream(transport: Transport): boolean {
    const refusal = upstreamRefusalError(transport.upstreamRefusal?.());
    if (!refusal) return false;
    const attempt = this.serverConnectionAttempt;
    if (!attempt || attempt.transport !== transport) return false;
    this.upstreamRefusal = refusal;
    this.endLinkAttempt(attempt, refusal, { kind: "fatal", message: refusal.message });
    return true;
  }

  private async routePendingInboundServerFrames(): Promise<boolean> {
    let processedInbound = false;
    const operation = this.serverInboundRouting.then(async () => {
      const transport = this.serverTransport;
      const carrier = this.serverCarrier;
      const generation = this.serverConnectionGeneration;
      if (!transport || this.pendingInboundServerFrames.length === 0) return;
      const frames = this.pendingInboundServerFrames.splice(0);
      processedInbound = true;
      this.serverInboundProcessed = true;
      const canonical: Uint8Array[] = [];
      for (const frame of frames) {
        const routed = transport.routeAuxiliaryWireFrame
          ? await transport.routeAuxiliaryWireFrame(frame)
          : frame;
        if (carrier) this.refreshAuxiliaryReceiveDeadline(transport, carrier, generation);
        if (transport !== this.serverTransport || generation !== this.serverConnectionGeneration)
          return;
        if (routed != null) canonical.push(normalizeTransportFrame(routed));
      }
      this.publishAuxiliaryTrace(transport);
      if (canonical.length > 0) {
        if (transport.sendWireFrames) transport.sendWireFrames(canonical);
        else for (const frame of canonical) transport.sendWireFrame(frame);
      }
      // Carrier ingress can change the result visible through every local peer,
      // including a subscriber whose evaluator pass began before this batch was
      // admitted. Require one distinct post-admission pass. This is deliberately
      // narrower than the general native tick scheduler, whose routine wakes
      // must remain coalescible to avoid self-sustaining peer-pump loops.
      this.notifyPeerTransportWork(true);
      if (carrier) {
        this.flushAuxiliaryOutbound(transport, carrier, this.serverConnectionGeneration);
      }
    });
    this.serverInboundRouting = operation.then(
      () => undefined,
      () => undefined,
    );
    await operation;
    return processedInbound;
  }

  private refreshAuxiliaryReceiveDeadline(
    transport: Transport,
    carrier: WebSocketCarrier,
    generation: number,
  ): void {
    if (
      this.closed ||
      transport !== this.serverTransport ||
      generation !== this.serverConnectionGeneration
    )
      return;
    let deadline = this.auxiliaryReceiveDeadlines.get(transport);
    if (!deadline) {
      deadline = new AuxiliaryReceiveDeadline(transport, (error) => {
        if (
          this.closed ||
          transport !== this.serverTransport ||
          generation !== this.serverConnectionGeneration
        )
          return;
        const failure = error instanceof Error ? error : new Error(errorMessage(error));
        const attempt = this.serverConnectionAttempt;
        if (attempt?.transport === transport) {
          this.finishServerConnectionAttempt(attempt, failure);
        } else {
          carrier.close();
          this.handleServerTransportError(failure, generation);
          void this.retirePeerTransport(transport).catch(reportAsyncRuntimeError);
        }
      });
      this.auxiliaryReceiveDeadlines.set(transport, deadline);
    }
    deadline.refresh();
  }

  private flushAuxiliaryOutbound(
    transport: Transport,
    carrier: WebSocketCarrier,
    generation: number,
  ): void {
    const receive = transport.recvAuxiliaryWireFrames;
    if (!receive) return;
    const frames = normalizeTransportFrames(receive.call(transport));
    if (frames.length > 0) this.sendServerFrames(frames, carrier, generation);
    this.publishAuxiliaryTrace(transport);
  }

  private publishAuxiliaryTrace(transport: Transport): void {
    const entries = transport.takeAuxiliaryTrace?.();
    if (!entries || entries.length === 0) return;
    for (const listener of this.auxiliaryTraceListeners) {
      listener(entries as AuxiliaryRelayTrace[]);
    }
  }

  private async watchAuxiliaryOutbound(
    transport: Transport,
    carrier: WebSocketCarrier,
    generation: number,
  ): Promise<void> {
    while (
      !this.closed &&
      transport === this.serverTransport &&
      carrier === this.serverCarrier &&
      generation === this.serverConnectionGeneration
    ) {
      const readiness = transport.auxiliaryOutboundReady?.();
      if (!readiness || typeof readiness === "boolean") return;
      await readiness;
      if (transport !== this.serverTransport || carrier !== this.serverCarrier) return;
      this.flushAuxiliaryOutbound(transport, carrier, generation);
    }
  }

  private sendServerFrames(
    frames: Uint8Array[],
    carrier: WebSocketCarrier,
    generation: number,
  ): void {
    // A retired connection's frames belong to its channel state; the next
    // connection must never carry them. Every carrier change starts a new
    // generation, so frames are only ever sent on the carrier they were made for.
    if (generation !== this.serverConnectionGeneration || carrier !== this.serverCarrier) return;
    void carrier.sendBatch(frames).catch((error) => {
      this.handleServerTransportError(error, generation);
    });
  }

  private forgetServerTransportError(): void {
    this.serverTransportError = null;
    this.serverTransportErrorRetrying = false;
    this.serverTransportErrorAwaitsAuth = false;
  }

  private handleServerTransportError(
    error: unknown,
    generation = this.serverConnectionGeneration,
    reconnecting = false,
  ): void {
    // A stale connection's errors are dropped, but a core failure belongs to
    // no connection: one raised while a reconnect replaced the connection
    // it began on is still the open client's failure.
    if (
      generation !== this.serverConnectionGeneration &&
      (this.closed || !isCoreTickFailedError(error))
    )
      return;
    const message = errorMessage(error);
    if (this.serverTransportError && message === "websocket closed") {
      // Keep the more telling error already published; only its escalation
      // from retrying to terminal is news.
      if (reconnecting || !this.serverTransportErrorRetrying) return;
      error = this.serverTransportError;
    }
    // The connection a renewable credential refusal ended closes on that same
    // error; the app's renewed token still reconnects it.
    if (error === this.serverTransportError && this.serverTransportErrorAwaitsAuth)
      reconnecting = true;
    this.serverTransportErrorAwaitsAuth = false;
    // Report the first error, and again when an error the client was
    // retrying through turns terminal.
    const report =
      this.serverTransportError === null || (this.serverTransportErrorRetrying && !reconnecting);
    this.serverTransportError = error instanceof Error ? error : new Error(message);
    this.serverTransportErrorRetrying = reconnecting;
    this.linkChanged();
    // An outage the client keeps reconnecting through leaves remote
    // subscriptions and writes' Global waits open: they resume on the next
    // connection (#3572, #3923).
    if (!reconnecting) this.failRemoteSubscriptions(this.serverTransportError);
    this.resolveServerTransportErrorWaiters(this.serverTransportError, reconnecting);
    if (report)
      this.serverTransportErrorCallback?.(this.serverTransportError, { retrying: reconnecting });
  }

  private finishServerConnectionAttempt(
    attempt: ServerConnectionAttempt,
    error: Error,
    publishError = true,
  ): void {
    if (attempt.finished) return;
    attempt.finished = true;
    this.linkChanged();
    attempt.outcome = error;
    attempt.resolveTerminal(error);
    const isCurrent =
      attempt === this.serverConnectionAttempt &&
      attempt.generation === this.serverConnectionGeneration &&
      attempt.carrier === this.serverCarrier;
    if (isCurrent) {
      this.serverConnectionGeneration += 1;
      // `serverPumpScheduled` stays as it is: a scheduled pump is a microtask
      // that always runs, clears the flag and pumps whichever link is
      // current by then, so the replacement link is not left unpumped.
      this.serverConnectionAttempt = null;
      this.serverCarrier = null;
    }
    attempt.carrier.close();
    const transport = attempt.transport;
    attempt.transport = null;
    if (transport) {
      if (transport === this.serverTransport) this.serverTransport = null;
      try {
        if (this.coreOperation) {
          const retirement = Promise.resolve(this.retirePeerTransport(transport));
          attempt.retirement = retirement;
          retirement.catch((retirementError) => {
            if (!this.closed) this.handleServerTransportError(retirementError);
          });
        } else {
          // A synchronous close is already complete. Avoid adding an
          // unnecessary promise barrier to the ordinary replacement path.
          this.retirePeerTransport(transport);
          attempt.retirement = null;
        }
      } catch (retirementError) {
        const retirement = Promise.reject(retirementError);
        attempt.retirement = retirement;
        retirement.catch((error) => {
          if (!this.closed) this.handleServerTransportError(error);
        });
      }
    }
    if (attempt.admission) {
      const admission = attempt.admission;
      attempt.admission = null;
      // Admitting this link told the core Db that connecting is over, but the
      // attempt that replaces this one still connects.
      const reportAgain = () => {
        this.reportedConnecting = null;
        this.reportBackendConnecting();
      };
      attempt.retirement = admission.then((transport) => {
        reportAgain();
        return this.retirePeerTransport(transport);
      }, reportAgain);
      attempt.retirement.catch((retirementError) => {
        if (!this.closed) this.handleServerTransportError(retirementError);
      });
    }
    // Keep retirement reachable after retry or terminal cleanup detaches the
    // attempt, including an admission that has not returned its transport yet.
    if (attempt.retirement) {
      this.serverReplacementRetirement = joinServerTransportRetirements(
        this.serverReplacementRetirement,
        attempt.retirement,
      );
      // Retry may own this barrier before any replacement consumes it.
      this.serverReplacementRetirement.catch(() => undefined);
    }
    if (isCurrent) {
      if (publishError) this.handleServerTransportError(error);
      this.resolveServerTransportWorkWaiters();
    }
  }

  private failRemoteSubscriptions(error: Error): void {
    for (const subscription of this.subscriptions.values()) {
      if (subscription.cancelled) continue;
      if (subscription.tier !== "remote") continue;
      this.failSubscription(subscription, error);
    }
  }

  private terminateSubscription(handle: number, subscription: SubscriptionState): void {
    if (this.subscriptions.get(handle) === subscription) this.subscriptions.delete(handle);
    this.retireSubscriptionResources(subscription);
  }

  private failSubscription(subscription: SubscriptionState, error: Error): void {
    if (subscription.cancelled) return;
    subscription.terminalError = error;
    this.retireSubscriptionResources(subscription);
    // Keep the terminal state addressable until unsubscribe: an asynchronous
    // opener may fail before executeSubscription installs the callback.
    this.deliverSubscriptionFailure(subscription);
  }

  private retireSubscriptionResources(subscription: SubscriptionState): void {
    if (subscription.cancelled) return;
    subscription.cancelled = true;
    subscription.spaces?.release();
    subscription.spaces = undefined;
    if (subscription.poolId !== undefined) this.pooledSubscriptions.delete(subscription.poolId);
    subscription.openingAbort?.abort();
    const source = subscription.source;
    subscription.source = undefined;
    if (source) {
      try {
        closeSubscriptionSource(source);
      } catch (cleanupError) {
        // Cleanup must not replace the causal error or prevent its delivery.
        console.error("Jazz subscription source cleanup failed", cleanupError);
      }
    }
  }

  private deliverSubscriptionFailure(subscription: SubscriptionState): void {
    if (
      !subscription.callback ||
      !subscription.terminalError ||
      subscription.terminalErrorDelivered
    )
      return;
    subscription.terminalErrorDelivered = true;
    try {
      subscription.callback(subscription.terminalError);
    } catch (callbackError) {
      setTimeout(() => {
        throw callbackError;
      }, 0);
    }
  }

  /**
   * The transport error a remote operation fails on. A write's Global wait
   * (`throughOutage`) only fails on one the client stops retrying: an outage
   * delays its settlement, it does not decide it (#3923).
   */
  private serverTransportErrorFor(throughOutage: boolean): Error | null {
    if (throughOutage && this.serverTransportErrorRetrying) return null;
    return this.serverTransportError;
  }

  private throwServerTransportErrorForTier(tier: string, throughOutage = false): void {
    if (tier !== "global" && tier !== "remote") return;
    const error = this.serverTransportErrorFor(throughOutage);
    if (error) throw error;
  }

  private waitForServerTransportError(
    tier: string,
    throughOutage = false,
  ): { promise: Promise<never>; cancel: () => void } | null {
    if (tier !== "global" && tier !== "remote") return null;
    const error = this.serverTransportErrorFor(throughOutage);
    if (error) {
      return {
        promise: Promise.reject(error),
        cancel: () => {},
      };
    }
    const waiter: ServerTransportErrorWaiter = {
      active: true,
      throughOutage,
      reject: () => {},
    };
    const promise = new Promise<never>((_, reject) => {
      waiter.reject = reject;
    });
    this.serverTransportErrorWaiters.push(waiter);
    return {
      promise,
      cancel: () => {
        if (!waiter.active) return;
        waiter.active = false;
        const index = this.serverTransportErrorWaiters.indexOf(waiter);
        if (index >= 0) this.serverTransportErrorWaiters.splice(index, 1);
      },
    };
  }

  private resolveServerTransportErrorWaiters(error: Error, retrying = false): void {
    const waiters = this.serverTransportErrorWaiters.splice(0);
    for (const waiter of waiters) {
      if (!waiter.active) continue;
      if (retrying && waiter.throughOutage) this.serverTransportErrorWaiters.push(waiter);
      else waiter.reject(error);
    }
  }

  private clearServerTransportErrorWaiters(): void {
    for (const waiter of this.serverTransportErrorWaiters) {
      waiter.active = false;
    }
    this.serverTransportErrorWaiters.length = 0;
  }

  private waitForServerTransportWork(
    tier: string,
    observedEpoch: number,
  ): { promise: Promise<void>; cancel: () => void } | null {
    if (tier !== "global" && tier !== "remote") return null;
    // Frames still waiting to be routed are not a reason to wake: their
    // arrival already advanced the epoch, and the pump that routes them
    // publishes again. Waking for them would spin in microtasks, starving the
    // very timer that runs that pump.
    if (this.serverTransportWorkEpoch !== observedEpoch) {
      return { promise: Promise.resolve(), cancel: () => {} };
    }
    const waiter: ServerTransportWorkWaiter = {
      active: true,
      resolve: () => {},
    };
    const promise = new Promise<void>((resolve) => {
      waiter.resolve = resolve;
    });
    this.serverTransportWorkWaiters.push(waiter);
    return {
      promise,
      cancel: () => {
        if (!waiter.active) return;
        waiter.active = false;
        const index = this.serverTransportWorkWaiters.indexOf(waiter);
        if (index >= 0) this.serverTransportWorkWaiters.splice(index, 1);
      },
    };
  }

  private notifyServerTransportWork(): void {
    this.serverTransportWorkEpoch += 1;
    this.resolveServerTransportWorkWaiters();
    this.wakePendingReads();
  }

  /** The core asked for a tick: is it news for the pending reads? */
  private noteTickRequest(urgency: string | null | undefined): void {
    // A synchronous binding (wasm) calls back during the poll that asked.
    if (this.pollingRead) return;
    // A deadline is news when it passes (its timer marks the tick then), not
    // when announced: a pending read re-announces its own on every poll.
    if (typeof urgency === "string" && urgency.startsWith("after:")) return;
    const counted = urgency === "immediate" ? this.db.tickRequests?.() : undefined;
    if (counted === undefined) {
      this.nativeWorkSinceTick = true;
      return;
    }
    // A later-turn callback (napi) covers every request since the last one.
    const fresh = counted - this.tickRequestsSeen;
    const own = Math.min(this.readTickRequests, fresh);
    this.tickRequestsSeen = counted;
    this.readTickRequests -= own;
    if (fresh > own) this.nativeWorkSinceTick = true;
  }

  /** Poll a pending read, keeping the ticks it asks for apart from news. */
  private pollPendingRead(result: PendingNativeRead): Uint8Array | null {
    const before = this.db.tickRequests?.();
    this.pollingRead = true;
    try {
      return result.poll();
    } finally {
      this.pollingRead = false;
      if (before !== undefined) {
        const after = this.db.tickRequests!();
        this.readTickRequests += Math.max(0, after - Math.max(before, this.tickRequestsSeen));
      }
    }
  }

  private wakePendingReads(): void {
    const wakes = [...this.ownerRuntime.pendingReadWakes];
    this.ownerRuntime.pendingReadWakes.clear();
    for (const wake of wakes) wake();
  }

  private resolveServerTransportWorkWaiters(): void {
    const waiters = this.serverTransportWorkWaiters.splice(0);
    for (const waiter of waiters) {
      if (waiter.active) waiter.resolve();
    }
  }
}

function normalizeTransportFrames(frames: unknown[]): Uint8Array[] {
  return frames.filter(
    (frame): frame is Uint8Array =>
      ArrayBuffer.isView(frame) && frame.constructor.name === "Uint8Array",
  );
}

function normalizeTransportFrame(frame: unknown): Uint8Array {
  const normalized = normalizeTransportFrames([frame])[0];
  if (!normalized) throw new Error("native transport returned a non-byte wire frame");
  return normalized;
}

function recordWrite(write: Write, writes: Map<string, Write>): TxId {
  const id = write.txId as TxId;
  writes.set(id, write);
  return id as TxId;
}

export function txIdFromContext(writeContext?: string | null): OpenTransactionId | undefined {
  if (!writeContext) return undefined;
  try {
    const parsed = JSON.parse(writeContext) as { transaction_id?: unknown };
    return typeof parsed.transaction_id === "string"
      ? (parsed.transaction_id as OpenTransactionId)
      : undefined;
  } catch {
    return undefined;
  }
}

export type EncodedBranchView = { head: unknown; base?: unknown };

/** Options of a view-aware partial-value update (`updateLargeValuesWithOptions`). */
type LargeValueUpdateOptions = {
  head?: unknown;
  base?: unknown;
  updatedAtMs?: number;
};

export function branchViewFromWriteContext(
  writeContext?: string | null,
): EncodedBranchView | undefined {
  if (!writeContext) return undefined;
  try {
    const parsed = JSON.parse(writeContext) as { branch_view?: unknown };
    if (!parsed.branch_view || typeof parsed.branch_view !== "object") return undefined;
    const view = parsed.branch_view as { head?: unknown; base?: unknown };
    return view.head == null ? undefined : { head: view.head, base: view.base };
  } catch {
    return undefined;
  }
}

function largeValueWriteHasIncompatibleIdentity(
  writeContext: string | null | undefined,
  runtimeAuthor: Uint8Array,
): boolean {
  if (!writeContext) return false;
  let parsed: {
    issuer?: unknown;
    user_id?: unknown;
    session?: unknown;
    attribution?: unknown;
  };
  try {
    parsed = JSON.parse(writeContext) as {
      issuer?: unknown;
      user_id?: unknown;
      session?: unknown;
      attribution?: unknown;
    };
    if (parsed.attribution !== undefined) return true;
    const hasSessionIdentity =
      parsed.issuer !== undefined || parsed.user_id !== undefined || parsed.session !== undefined;
    if (!hasSessionIdentity) return false;
  } catch {
    return false;
  }
  try {
    const session = sessionFromWriteContext(writeContext);
    return session === null || !sameBytes(session.identity, runtimeAuthor);
  } catch {
    return true;
  }
}

function rejectAttributedBranchWrite(
  attribution: Uint8Array | undefined,
  branchView: EncodedBranchView | undefined,
): void {
  if (attribution && branchView) {
    throw new Error("Backend-attributed writes do not support branch views");
  }
}

function sessionFromWriteContext(writeContext?: string | null): RuntimeSession | null {
  if (!writeContext) return null;
  try {
    const parsed = JSON.parse(writeContext) as {
      account_id?: unknown;
      issuer?: unknown;
      user_id?: unknown;
      claims?: unknown;
      authMode?: unknown;
      attribution?: unknown;
      [TRUSTED_RESERVED_SESSION_TOKEN_FIELD]?: unknown;
      session?: {
        account_id?: unknown;
        issuer?: unknown;
        user_id?: unknown;
        claims?: unknown;
        authMode?: unknown;
        [TRUSTED_RESERVED_SESSION_TOKEN_FIELD]?: unknown;
      };
    };
    if (parsed.attribution === SYSTEM_AUTHOR_ID) {
      throw new Error("Native runtime public session uses reserved issuer");
    }
    const attributedAuthor =
      typeof parsed.attribution === "string"
        ? parseCanonicalAuthorSubject(parsed.attribution)
        : null;
    if (attributedAuthor?.issuer === SYSTEM_SESSION_ISSUER) {
      throw new Error("Native runtime public session uses reserved issuer");
    }
    const userId =
      attributedAuthor?.user_id ??
      (typeof parsed.user_id === "string"
        ? parsed.user_id
        : typeof parsed.session?.user_id === "string"
          ? parsed.session.user_id
          : undefined);
    if (!userId || !isUsableSubject(userId)) return null;
    const issuer = attributedAuthor?.issuer ?? parsed.session?.issuer ?? parsed.issuer;
    if (typeof issuer !== "string" || !isUsableSubject(issuer)) {
      throw new Error("session is missing issuer");
    }
    const session: Pick<Session, "account_id" | "issuer" | "user_id" | "authMode"> = {
      account_id: parsedAccountId(
        attributedAuthor ? attributedAuthor.account_id : (parsed.session ?? parsed).account_id,
      ),
      issuer,
      user_id: userId,
      authMode: (typeof parsed.session?.authMode === "string"
        ? parsed.session.authMode
        : typeof parsed.authMode === "string"
          ? parsed.authMode
          : "external") as Session["authMode"],
    };
    assertPublicSessionIssuer(
      session.issuer,
      session.user_id,
      session.authMode,
      parsed.session?.[TRUSTED_RESERVED_SESSION_TOKEN_FIELD] ??
        parsed[TRUSTED_RESERVED_SESSION_TOKEN_FIELD],
      session.account_id,
    );
    const reservedToken =
      parsed.session?.[TRUSTED_RESERVED_SESSION_TOKEN_FIELD] ??
      parsed[TRUSTED_RESERVED_SESSION_TOKEN_FIELD];
    const claims = sessionClaims(parsed.session?.claims ?? parsed.claims, session);
    return {
      ...session,
      claims,
      identity: authorBytesForSession(session),
      backendAuthority:
        session.issuer === SYSTEM_SESSION_ISSUER &&
        session.user_id === SYSTEM_AUTHOR_ID &&
        isTrustedReservedSession(session, reservedToken),
    };
  } catch (error) {
    if (
      error instanceof Error &&
      (error.message === "session is missing issuer" ||
        error.message === "session has invalid account_id" ||
        error.message === "Native runtime public session uses reserved issuer")
    ) {
      throw error;
    }
    return null;
  }
}

function assertPublicSessionIssuer(
  issuer: string,
  userId: string,
  authMode: string | undefined,
  trustedToken?: unknown,
  accountId?: string,
): void {
  if (
    isReservedJazzIssuer(issuer) &&
    !(
      (authMode === "device-account" || authMode === "anonymous" || authMode === "external") &&
      isTrustedReservedSession(
        { issuer, user_id: userId, authMode, account_id: accountId },
        trustedToken,
      )
    )
  ) {
    throw new Error("Native runtime public session uses reserved issuer");
  }
}

function updatedAtMsFromWriteContext(writeContext?: string | null): number | undefined {
  if (!writeContext) return undefined;
  let parsed: { updated_at?: unknown };
  try {
    parsed = JSON.parse(writeContext) as { updated_at?: unknown };
  } catch {
    return undefined;
  }
  if (typeof parsed.updated_at !== "number") return undefined;
  if (!Number.isSafeInteger(parsed.updated_at) || parsed.updated_at < 0) {
    throw new Error("updatedAt must be a nonnegative safe integer");
  }
  return parsed.updated_at;
}

/**
 * The explicit `$updatedAt` a write names (a backfill or import), or
 * `null` for an ordinary write. An ordinary write carries no time: the
 * replica's clock stamps it while it is pending, and the authority's clock
 * stamps it when it accepts it, so its `$updatedAt` is the acceptance
 * time, not the device clock at authoring (an offline edit synced later is
 * stamped when it syncs), and a device with a fast clock is not refused
 * for writing in the future. `$acceptedAt` is always the acceptance time,
 * read from the version's accepted position, whatever `$updatedAt` says.
 */
export function effectiveUpdatedAtMs(writeContext?: string | null): number | null {
  return updatedAtMsFromWriteContext(writeContext) ?? null;
}

function txStateMessage(
  openTransactionId: string,
  completedBatches: Map<string, CompletedTx>,
): string {
  const completed = completedBatches.get(openTransactionId);
  if (completed?.state === "committed") {
    return `open transaction ${openTransactionId} is already committed`;
  }
  return `open transaction ${openTransactionId} has already been completed or was never opened`;
}

function commitTransactionMessage(
  openTransactionId: string,
  completedBatches: Map<string, CompletedTx>,
): string {
  const message = txStateMessage(openTransactionId, completedBatches);
  return completedBatches.get(openTransactionId)?.state === "committed"
    ? `Write error: ${message}`
    : `Commit transaction failed: Write error: ${message}`;
}

function rollbackTransactionMessage(
  openTransactionId: string,
  completedBatches: Map<string, CompletedTx>,
): string {
  const message = txStateMessage(openTransactionId, completedBatches);
  return completedBatches.get(openTransactionId)?.state === "committed"
    ? `Write error: ${message}`
    : `Rollback transaction failed: Write error: ${message}`;
}

function assertTransactionReadOpen(
  optionsJson: string | null | undefined,
  pendingTxs: Map<string, PendingTx>,
  completedTxs: Map<string, CompletedTx>,
): void {
  const openTransactionId = openTransactionIdFromOptions(optionsJson);
  if (!openTransactionId || pendingTxs.has(openTransactionId)) return;
  throw new Error(
    `Query setup failed: Write error: ${txStateMessage(openTransactionId, completedTxs)}`,
  );
}

function pendingTxFromOptions(
  optionsJson: string | null | undefined,
  pendingTxs: Map<string, PendingTx>,
): PendingTx | undefined {
  const openTransactionId = openTransactionIdFromOptions(optionsJson);
  return openTransactionId ? pendingTxs.get(openTransactionId) : undefined;
}

export function openTransactionIdFromOptions(
  optionsJson?: string | null,
): OpenTransactionId | undefined {
  if (!optionsJson) return undefined;
  try {
    const parsed = JSON.parse(optionsJson) as { transaction_id?: unknown };
    return typeof parsed.transaction_id === "string"
      ? (parsed.transaction_id as OpenTransactionId)
      : undefined;
  } catch {
    return undefined;
  }
}

export function readOptions(
  tier?: string | null,
  includeDeleted = false,
  optionsJson?: string | null,
): unknown {
  const options = optionsJson == null ? ({} as Record<string, unknown>) : JSON.parse(optionsJson);
  const readOptions: Record<string, unknown> = {};
  if (tier != null) readOptions.tier = tier;
  if (includeDeleted) readOptions.include_deleted = true;
  if (
    typeof options.first_load_remote_wait_ms === "number" &&
    options.first_load_remote_wait_ms > 0
  ) {
    readOptions.first_load_remote_wait_ms = options.first_load_remote_wait_ms;
  }
  const readView = options.read_view ?? options.readView;
  if (readView != null) readOptions.read_view = readView;
  if (Array.isArray(options.splices) && options.splices.length > 0) {
    readOptions.splices = options.splices;
  }
  if (typeof options.as_of_ms === "number") readOptions.as_of_ms = options.as_of_ms;
  return readOptions;
}

/** A read whose initial load may wait for the server (`firstLoadRemoteWaitMs`). */
function readFirstLoadWaitsForRemote(optionsJson?: string | null): boolean {
  if (optionsJson == null) return false;
  try {
    const options = JSON.parse(optionsJson) as {
      first_load_remote_wait_ms?: unknown;
    };
    return (
      typeof options.first_load_remote_wait_ms === "number" && options.first_load_remote_wait_ms > 0
    );
  } catch {
    return false;
  }
}

export function assertSupportedReadOptions(
  tier?: string | null,
  optionsJson?: string | null,
): void {
  if (tier != null && !["local-first", "remote", "local-only"].includes(tier)) {
    throw new Error(`Native runtime received unsupported read tier '${tier}'`);
  }
  if (optionsJson != null) JSON.parse(optionsJson);
}

function parsedAccountId(value: unknown): string | undefined {
  if (value === undefined) return undefined;
  if (
    typeof value !== "string" ||
    !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(value)
  ) {
    throw new Error("session has invalid account_id");
  }
  return value;
}

function readSession(sessionJson?: string | null): RuntimeSession | null {
  if (sessionJson == null) return null;
  const parsed = JSON.parse(sessionJson) as {
    account_id?: unknown;
    issuer?: unknown;
    user_id?: unknown;
    claims?: unknown;
    authMode?: unknown;
    [TRUSTED_RESERVED_SESSION_TOKEN_FIELD]?: unknown;
  };
  if (typeof parsed.user_id !== "string" || !isUsableSubject(parsed.user_id)) {
    throw new Error("Native runtime session is missing user_id");
  }
  if (typeof parsed.issuer !== "string" || !isUsableSubject(parsed.issuer)) {
    throw new Error("Native runtime session is missing issuer");
  }
  const session = {
    account_id: parsedAccountId(parsed.account_id),
    issuer: parsed.issuer,
    user_id: parsed.user_id,
    authMode: (typeof parsed.authMode === "string"
      ? parsed.authMode
      : "external") as Session["authMode"],
  };
  assertPublicSessionIssuer(
    session.issuer,
    session.user_id,
    session.authMode,
    parsed[TRUSTED_RESERVED_SESSION_TOKEN_FIELD],
    session.account_id,
  );
  const backendAuthority =
    session.issuer === SYSTEM_SESSION_ISSUER &&
    session.user_id === SYSTEM_AUTHOR_ID &&
    isTrustedReservedSession(session, parsed[TRUSTED_RESERVED_SESSION_TOKEN_FIELD]);
  return {
    ...session,
    claims: sessionClaims(parsed.claims, session),
    identity: authorBytesForSession(session),
    backendAuthority,
  };
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function canonicalJson(value: unknown): string {
  if (value === null || typeof value === "boolean" || typeof value === "string") {
    return JSON.stringify(value);
  }
  if (typeof value === "number") return Number.isFinite(value) ? JSON.stringify(value) : "null";
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  if (isRecord(value)) {
    return `{${Object.keys(value)
      .sort()
      .map((key) => `${JSON.stringify(key)}:${canonicalJson(value[key])}`)
      .join(",")}}`;
  }
  return "null";
}

function sessionClaims(
  rawClaims: unknown,
  session: { issuer: string; user_id: string; authMode?: string },
): Record<string, unknown> {
  return {
    ...(isRecord(rawClaims) ? rawClaims : {}),
    iss: session.issuer,
    sub: session.user_id,
  };
}

function closeSubscriptionSource(source: SubscriptionSource): void {
  source.close();
}

export function queryIncludesDeleted(queryJson: string): boolean {
  try {
    return (JSON.parse(queryJson) as { include_deleted?: unknown }).include_deleted === true;
  } catch {
    return false;
  }
}

export function queryHasArraySubqueries(queryJson: string): boolean {
  try {
    const value = (JSON.parse(queryJson) as { array_subqueries?: unknown }).array_subqueries;
    return Array.isArray(value) && value.length > 0;
  } catch {
    return false;
  }
}

function nativeQueryInput(queryJson: string, schema: WasmSchema): NativeQueryInput {
  return encodeQueryJson(queryJson, schema);
}

export function assertNoUnsupportedPermissionIntrospection(queryJson: string): void {
  if (!queryContainsPermissionIntrospection(queryJson)) return;
  throw new Error(
    "Native runtime does not support permission-introspection query columns or predicates " +
      "($canRead) until unified policy lowering exists.",
  );
}

function queryContainsPermissionIntrospection(queryJson: string): boolean {
  const parsed = JSON.parse(queryJson) as {
    conditions?: unknown;
    relation_ir?: unknown;
    select?: unknown;
    select_columns?: unknown;
    array_subqueries?: unknown;
  };
  return (
    selectedColumnsContainPermissionIntrospection(parsed.select_columns ?? parsed.select) ||
    flatConditionsContainPermissionIntrospection(parsed.conditions) ||
    relationIrContainsPermissionPredicate(parsed.relation_ir) ||
    relationIrContainsPermissionProjection(parsed.relation_ir) ||
    arraySubqueriesContainPermissionIntrospection(parsed.array_subqueries)
  );
}

function relationIrContainsPermissionPredicate(value: unknown): boolean {
  return predicateIrContainsPermissionIntrospection(value);
}

function relationIrContainsPermissionProjection(value: unknown): boolean {
  if (!value || typeof value !== "object") return false;
  if (Array.isArray(value)) return value.some(relationIrContainsPermissionProjection);
  const record = value as Record<string, unknown>;
  const project = record.Project;
  if (project && typeof project === "object") {
    const columns = (project as { columns?: unknown }).columns;
    if (Array.isArray(columns)) {
      for (const entry of columns) {
        if (!entry || typeof entry !== "object") continue;
        const projection = entry as { expr?: unknown; source?: unknown };
        const column = readProjectedColumnRef(projection.expr ?? projection.source);
        if (column && isPermissionIntrospectionColumn(column)) return true;
      }
    }
  }
  return Object.values(record).some(relationIrContainsPermissionProjection);
}

function readMagicPredicateColumn(value: unknown): string | null {
  if (!value || typeof value !== "object") return null;
  const record = value as { left?: unknown; column?: unknown };
  return readColumnRef(record.left ?? record.column);
}

function readProjectedColumnRef(value: unknown): string | null {
  if (!value || typeof value !== "object") return null;
  if ("Column" in value) {
    return readColumnRef((value as { Column?: unknown }).Column);
  }
  return readColumnRef(value);
}

function selectedColumnsContainPermissionIntrospection(value: unknown): boolean {
  if (!Array.isArray(value)) return false;
  return value.some(
    (column) =>
      typeof column === "string" && isPermissionIntrospectionColumn(unqualifiedColumn(column)),
  );
}

function flatConditionsContainPermissionIntrospection(value: unknown): boolean {
  if (!Array.isArray(value)) return false;
  return value.some(predicateIrContainsPermissionIntrospection);
}

function arraySubqueriesContainPermissionIntrospection(value: unknown): boolean {
  if (!Array.isArray(value)) return false;
  return value.some((entry) => {
    if (!entry || typeof entry !== "object") return false;
    const record = entry as {
      filters?: unknown;
      nested_arrays?: unknown;
      select?: unknown;
      select_columns?: unknown;
    };
    return (
      selectedColumnsContainPermissionIntrospection(record.select_columns ?? record.select) ||
      arrayFiltersContainPermissionIntrospection(record.filters) ||
      arraySubqueriesContainPermissionIntrospection(record.nested_arrays)
    );
  });
}

function arrayFiltersContainPermissionIntrospection(value: unknown): boolean {
  if (!Array.isArray(value)) return false;
  return value.some(predicateIrContainsPermissionIntrospection);
}

function predicateIrContainsPermissionIntrospection(value: unknown): boolean {
  if (!value || typeof value !== "object") return false;
  if (Array.isArray(value)) return value.some(predicateIrContainsPermissionIntrospection);
  const record = value as Record<string, unknown>;

  // Preserve support for the legacy flat/array predicate envelopes while the
  // query adapter emits canonical predicate IR for all new queries.
  if (
    typeof record.op === "string" &&
    typeof record.column === "string" &&
    isPermissionIntrospectionColumn(unqualifiedColumn(record.column))
  ) {
    return true;
  }

  for (const key of ["Eq", "Ne", "Gt", "Ge", "Lt", "Le", "IsNull", "IsNotNull", "Contains"]) {
    const legacyPredicate = record[key];
    if (!legacyPredicate || typeof legacyPredicate !== "object") continue;
    const column = (legacyPredicate as { column?: unknown }).column;
    if (typeof column === "string" && isPermissionIntrospectionColumn(unqualifiedColumn(column))) {
      return true;
    }
  }

  const canonicalColumn =
    readMagicPredicateColumn(record.Cmp) ??
    readMagicPredicateColumn(record.In) ??
    readMagicPredicateColumn(record.IsNull) ??
    readMagicPredicateColumn(record.IsNotNull) ??
    readMagicPredicateColumn(record.Contains) ??
    readMagicPredicateColumn(record.StartsWith) ??
    readMagicPredicateColumn(record.EndsWith);
  if (canonicalColumn && isPermissionIntrospectionColumn(unqualifiedColumn(canonicalColumn))) {
    return true;
  }

  // This recursive walk deliberately includes And/Or/Not and nested array
  // filters. A forbidden column must be rejected regardless of predicate shape.
  return Object.entries(record).some(
    ([key, child]) => key !== "Literal" && predicateIrContainsPermissionIntrospection(child),
  );
}

function unqualifiedColumn(column: string): string {
  return stripColumnQualifier(column);
}

export function subscriptionOutputColumns(
  queryJson: string,
  schema: WasmSchema,
): SubscriptionOutputColumns {
  const parsed = JSON.parse(queryJson) as {
    table?: unknown;
    select?: unknown;
    select_columns?: unknown;
    array_subqueries?: unknown;
    relation_ir?: unknown;
  };
  if (typeof parsed.table !== "string") {
    throw new Error("Native runtime only supports table queries in this slice");
  }
  return {
    rootTable: parsed.table,
    rootColumns: outputColumnsForTable(
      parsed.table,
      schema,
      readSelectColumns(parsed.select_columns ?? parsed.select),
      readQueryArraySubqueries(parsed.array_subqueries, parsed.table, schema) ?? [],
    ),
  };
}

/**
 * Compile the native producer's named terminal path and packed row payloads
 * into the logical edit shape consumed by the TypeScript materializer.
 */
function decodeRuntimeTerminalOperations(
  operations: readonly NativeTerminalOperation[] | undefined,
  rootColumns: readonly ColumnDescriptor[] | undefined,
): RuntimeTerminalOperation[] | undefined {
  if (!operations || operations.length === 0) return undefined;

  return operations.map((operation) => {
    let columns = rootColumns;
    let targetColumns: readonly ColumnDescriptor[] | undefined;
    const path: RuntimeTerminalOperation["path"] = operation.path.map((segment) => {
      if ("Key" in segment) return { Key: terminalKey(segment.Key) };

      if (!columns) {
        throw new Error("native terminal collection path requires subscription output columns");
      }

      const collectionName = segment.Collection.startsWith(HIDDEN_INCLUDE_COLUMN_PREFIX)
        ? segment.Collection.slice(HIDDEN_INCLUDE_COLUMN_PREFIX.length)
        : segment.Collection;
      const collectionIndex = columns.findIndex((column) => column.name === collectionName);
      const collectionType = columns[collectionIndex]?.column_type;
      if (collectionType?.type !== "Array" || collectionType.element.type !== "Row") {
        throw new Error(`native terminal operation addressed unknown collection ${collectionName}`);
      }
      columns = collectionType.element.columns;
      targetColumns = columns;
      return { Collection: collectionIndex };
    });

    const edit = operation.edit;
    if ("Insert" in edit) {
      if (!targetColumns) throw new Error("native terminal insert has no collection target");
      const id = terminalPayloadRowId(edit.Insert.key);
      return {
        root_key: terminalKey(operation.root_key),
        path,
        edit: {
          Insert: {
            index: edit.Insert.index,
            key: terminalKey(edit.Insert.key),
            row: decodeNativeTerminalRow(id, targetColumns, terminalBytes(edit.Insert.value)),
          },
        },
      };
    }
    if ("Update" in edit) {
      if (!targetColumns) throw new Error("native terminal update has no collection target");
      const id = terminalPayloadRowId(edit.Update.key);
      return {
        root_key: terminalKey(operation.root_key),
        path,
        edit: {
          Update: {
            key: terminalKey(edit.Update.key),
            row: decodeNativeTerminalRow(id, targetColumns, terminalBytes(edit.Update.value)),
          },
        },
      };
    }
    if ("Remove" in edit) {
      return {
        root_key: terminalKey(operation.root_key),
        path,
        edit: { Remove: { key: terminalKey(edit.Remove.key) } },
      };
    }
    return {
      root_key: terminalKey(operation.root_key),
      path,
      edit: {
        Move: { key: terminalKey(edit.Move.key), index: edit.Move.index },
      },
    };
  });
}

/** Materializer keys stay number arrays; NAPI and WASM hand over `Uint8Array`s. */
function terminalKey(bytes: NativeTerminalBytes): number[] {
  return Array.isArray(bytes) ? bytes : Array.from(bytes);
}

/** Row payloads are decoded straight from a native `Uint8Array` without a copy. */
function terminalBytes(bytes: NativeTerminalBytes): Uint8Array {
  return bytes instanceof Uint8Array ? bytes : Uint8Array.from(bytes);
}

/** Decode the leading UUID key field from the ordered record-key carrier. */
function terminalPayloadRowId(encoded: NativeTerminalBytes): string {
  const bytes = terminalBytes(encoded);
  if (bytes.length < 17 || bytes[0] !== 10) {
    throw new Error("terminal key must begin with a UUID row key");
  }
  return formatUuid(bytes.subarray(1, 17));
}

function outputColumnsForTable(
  table: string,
  schema: WasmSchema,
  select: string[] | undefined,
  arraySubqueries: readonly QueryArraySubquery[],
  rootTerminal = true,
): ColumnDescriptor[] {
  const tableSchema = resolveQueryTable(schema, table);
  if (!tableSchema) throw new Error(`missing schema for subscription table ${table}`);
  const wildcard = select === undefined;
  const selected = select ?? tableSchema.columns.map((column) => column.name);
  const columns = selected
    .map((columnName) => {
      const declared = tableSchema.columns.find((column) => column.name === columnName);
      if (declared) return wildcard && rootTerminal ? { ...declared, sparse: true } : declared;
      const magicType = magicColumnType(columnName);
      return magicType
        ? ({
            name: columnName,
            column_type: magicType,
            nullable: columnName === "$deletedAt" || columnName.startsWith("$deletedBy"),
          } satisfies ColumnDescriptor)
        : undefined;
    })
    .filter((column): column is ColumnDescriptor => column !== undefined);

  for (const subquery of arraySubqueries) {
    const childColumns = outputColumnsForTable(
      subquery.table,
      schema,
      subquery.select,
      subquery.nestedArrays ?? [],
      false,
    );
    columns.push({
      name: subquery.columnName,
      column_type: {
        type: "Array",
        element: { type: "Row", columns: childColumns },
      },
      nullable: false,
    });
  }

  return columns;
}

export function addNestedOuterColumns(queryJson: string): string {
  const parsed = JSON.parse(queryJson) as { array_subqueries?: unknown };
  addNestedOuterColumnsToSubqueries(parsed.array_subqueries);
  return JSON.stringify(parsed);
}

function addNestedOuterColumnsToSubqueries(subqueries: unknown): void {
  if (!Array.isArray(subqueries)) return;
  for (const entry of subqueries) {
    if (!entry || typeof entry !== "object") continue;
    const record = entry as {
      select_columns?: unknown;
      nested_arrays?: unknown;
    };
    if (Array.isArray(record.select_columns) && Array.isArray(record.nested_arrays)) {
      for (const nested of record.nested_arrays) {
        if (!nested || typeof nested !== "object") continue;
        const outerColumn = (nested as { outer_column?: unknown }).outer_column;
        if (typeof outerColumn !== "string") continue;
        const column = stripColumnQualifier(outerColumn);
        if (!(readSelectColumns(record.select_columns) ?? []).includes(column)) {
          record.select_columns.push(column);
        }
      }
    }
    addNestedOuterColumnsToSubqueries(record.nested_arrays);
  }
}

/** One turn of the host's task queue, without a timer (no clamp, no fake clock). */
function hostTurn(): Promise<void> {
  if (typeof setImmediate === "function") return new Promise((resolve) => setImmediate(resolve));
  if (typeof MessageChannel !== "undefined") {
    return new Promise((resolve) => {
      const channel = new MessageChannel();
      channel.port1.onmessage = () => {
        channel.port1.close();
        resolve();
      };
      channel.port2.postMessage(null);
    });
  }
  return sleep(0);
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function rejectedWaitError(
  transactionId: TxId,
  error: unknown,
): {
  kind: "rejected";
  transactionId: TxId;
  code: string;
  reason: string;
  /** An Error-compatible diagnostic for direct native callers. */
  message: string;
} | null {
  if (isCoreTransactionConflict(error)) return transactionConflictRejection(transactionId, error);
  if (!isCoreWriteRejection(error)) return null;
  return queuedWriteRejection(transactionId, error);
}

/**
 * A queued serializable commit that fails its local serializability check settles
 * its reserved transaction with core `TransactionConflict`. Surface it as the
 * same structured rejection an authority rejection produces, keeping the
 * `transaction_conflict` code so callers can tell a local conflict from an
 * authority `serialization_conflict`.
 */
function transactionConflictRejection(
  transactionId: TxId,
  error: unknown,
): {
  kind: "rejected";
  transactionId: TxId;
  code: string;
  reason: string;
  message: string;
} {
  const message = errorMessage(error);
  const rejection = {
    kind: "rejected" as const,
    transactionId,
    code: "transaction_conflict",
    reason: /^\(transaction_conflict\):\s*(.*)$/s.exec(message)?.[1] || message,
    message,
  };
  Object.defineProperty(rejection, "message", { enumerable: false });
  return rejection;
}

function queuedWriteRejection(
  transactionId: TxId,
  error: unknown,
): {
  kind: "rejected";
  transactionId: TxId;
  code: string;
  reason: string;
  /** An Error-compatible diagnostic for direct native callers. */
  message: string;
} {
  const message = errorMessage(error);
  const rejection: {
    kind: "rejected";
    transactionId: TxId;
    code: string;
    reason: string;
    message: string;
  } = {
    kind: "rejected",
    transactionId,
    code: rejectionCode(nativeCoreErrorReason(error)),
    reason: rejectionReason(message, nativeCoreErrorReason(error)),
    message,
  };
  // Worker transport intentionally carries only the enumerable structured
  // fields. Native callers also inspect rejected promises like Errors, so
  // retain Rust's diagnostic without widening that transport payload.
  Object.defineProperty(rejection, "message", { enumerable: false });
  return rejection;
}

function writeOrNormalizeRejection<T>(
  operation: "Insert" | "Restore" | "Update" | "Upsert" | "Delete",
  write: () => T,
): T {
  try {
    return write();
  } catch (error) {
    if (isCoreWriteRejection(error)) {
      const message = errorMessage(error);
      const reason = extractWriteRejectedReason(message) ?? message;
      // A synchronous NAPI throw carries no reason, but a denial's message
      // leads with it. Either way the caller gets the code a rejected wait
      // would carry, so one check handles a denial wherever it is decided.
      const coreReason =
        nativeCoreErrorReason(error) ??
        (reason.startsWith("authorization_denied:") ? "authorization_denied" : undefined);
      const space = pendingSpace(error);
      throw Object.assign(new Error(`${operation} failed: WriteError("${reason}")`), {
        code: rejectionCode(coreReason),
        ...(space && { reason: coreReason, space }),
      });
    }
    throw error;
  }
}

function writeError(
  operation: "Insert" | "Restore" | "Update" | "Upsert" | "Delete",
  reason: string,
): Error {
  return new Error(`${operation} failed: WriteError("${reason.replaceAll('"', '\\"')}")`);
}

function normalizeWriteSetupMessage(message: string): string {
  const missingRequiredColumn = /^missing required column ([A-Za-z_$][\w$]*)$/.exec(message);
  if (missingRequiredColumn) {
    return `missing required field \`${missingRequiredColumn[1]}\``;
  }
  return message;
}

function errorMessage(error: unknown): string {
  if (error instanceof Error) return error.message;
  if (error && typeof error === "object") {
    const message = (error as { message?: unknown }).message;
    if (typeof message === "string" && message.trim()) return message;
    try {
      return JSON.stringify(error);
    } catch {
      return Object.prototype.toString.call(error);
    }
  }
  return String(error);
}

/** The refusal the engine gives a peer of another identity, with its reason. */
function identityMismatchError(
  message = "a store configured as one user serves only its own identity's peers",
): Error {
  return Object.assign(new Error(message), {
    code: "protocol",
    reason: "identity_mismatch" satisfies NativeCoreErrorReason,
  });
}

function contextualError(context: string, error: unknown): Error {
  const cause = error instanceof Error ? error : new Error(errorMessage(error));
  return new Error(`${context}: ${cause.message}`, { cause });
}

/**
 * The rejection code of each core reason a rejected wait can carry. Reasons
 * with no code of their own are a plain `write_rejected`.
 */
const REJECTION_CODES_BY_REASON: Readonly<Record<NativeCoreErrorReason, string>> = {
  authorization_denied: "permission_denied",
  client_clock_too_far_ahead: "client_clock_too_far_ahead",
  serialization_conflict: "serialization_conflict",
  row_already_deleted: "write_rejected",
  row_already_exists: "write_rejected",
  row_not_deleted: "write_rejected",
  missing_required: "write_rejected",
  branch_move: "write_rejected",
  missing_chunks: "write_rejected",
  predecessor_rejected: "write_rejected",
  write_discarded: "write_rejected",
  schema_version_not_deployed: "write_rejected",
  // A refused subscriber, never a write's fate.
  identity_mismatch: "write_rejected",
  // A skipped catalogue version, never a write's fate.
  schema_version_unsupported: "write_rejected",
  // A text merge the server's build can't run: the write stays as it was.
  unsupported_merge_function: "write_rejected",
  // Refused when the call is made (the key or the space's root is missing),
  // never a write's fate once it is accepted.
  "key-pending": "write_rejected",
  "space-pending": "write_rejected",
  // A write of an encrypted text column over a link without encrypted text
  // merges: refused by the authority, a write's fate.
  "encrypted-text-merge-unsupported": "write_rejected",
  // A strict read that cannot establish an encrypted text cell's effective
  // value yet, never a write's fate.
  "merge-pending": "write_rejected",
  // A resolution's fate (E2EE protocol R20): only the runtime's own
  // resolution commits carry them.
  "no-such-pending": "write_rejected",
  "already-resolved": "write_rejected",
  "stale-inputs": "write_rejected",
  malformed: "write_rejected",
  // A text-merge or chunked write over a version a history truncation
  // removed: refused by the authority, a write's fate.
  base_truncated: "write_rejected",
  // A write to a row `jazz.eraseRows` erased: refused by the authority.
  row_erased: "write_rejected",
  // The write may be in place, as when a thin client's connection ends
  // before the answer: an app must not blindly make it again.
  outcome_unknown: "outcome_unknown",
};

/** A rejected wait's code, from the core reason every binding carries on it. */
function rejectionCode(reason: NativeCoreErrorReason | undefined): string {
  return reason === undefined ? "write_rejected" : REJECTION_CODES_BY_REASON[reason];
}

/**
 * Readable reasons for authority rejections whose diagnostic is an internal
 * detail, the same text `onMutationError` events carry.
 */
const READABLE_REJECTION_REASONS: Readonly<Record<string, string>> = {
  permission_denied: "Write rejected by server authorization",
  serialization_conflict: "Serializable transaction conflicted with another write",
  client_clock_too_far_ahead: "Client clock is too far ahead",
};

function rejectionReason(message: string, coreReason: NativeCoreErrorReason | undefined): string {
  const reason = extractWriteRejectedReason(message);
  if (reason === null) return message;
  return READABLE_REJECTION_REASONS[rejectionCode(coreReason)] ?? (reason || "Write rejected");
}

/** Whether a native error is a core `TransactionConflict` error, decided by its stable core code. */
function isCoreTransactionConflict(error: unknown): boolean {
  return nativeCoreErrorCode(error) === "transaction_conflict";
}

/** Whether a native error is a core `WriteRejected` error, decided by its stable core code. */
function isCoreWriteRejection(error: unknown): boolean {
  return nativeCoreErrorCode(error) === "write_rejected";
}

/** Parse the exact stable Rust `Error` display prefix without matching quoted diagnostics. */
function extractWriteRejectedReason(message: string): string | null {
  const match = /^WriteRejected:\s*(.*)$/s.exec(message);
  return match ? match[1]! : null;
}

export function encodeQueryJson(queryJson: string, schema: WasmSchema): Uint8Array {
  const parsed = JSON.parse(queryJson) as {
    array_subqueries?: unknown;
    after?: unknown;
    conditions?: unknown;
    table?: unknown;
    limit?: unknown;
    relation_ir?: unknown;
    offset?: unknown;
    order_by?: unknown;
    orderBy?: unknown;
    select?: unknown;
    select_columns?: unknown;
  };
  if (typeof parsed.table !== "string") {
    throw new Error("Native runtime only supports table queries in this slice");
  }
  const table = parsed.table;
  if (parsed.relation_ir != null) {
    if (parsed.after !== undefined) throw unsupportedQueryEncodingError("after with relation_ir");
    const lossless = parseRelationQueryJsonLossless(queryJson) as {
      relation_ir?: unknown;
    };
    if (!lossless.relation_ir || typeof lossless.relation_ir !== "object") {
      throw new Error("Relation query is missing relation_ir");
    }
    // Every relational query crosses the native boundary in Query.relation.
    // Rust normalizes non-union relations into the ordinary Query shape and
    // retains unions only where occurrence identity requires it.
    return queryWithPredicates(table, [], {
      relation: lossless.relation_ir,
      select: readSelectColumns(parsed.select_columns ?? parsed.select),
      partial: readPartialSelects(parsed.select_columns),
      arraySubqueries: readQueryArraySubqueries(parsed.array_subqueries, table, schema),
    });
  }
  const predicates = readFlatConditions(parsed.conditions);
  if (!predicates) throw unsupportedQueryEncodingError();
  if (parsed.after !== undefined && !isRecord(parsed.after))
    throw unsupportedQueryEncodingError("after");
  return queryWithPredicates(
    table,
    predicates.map((filter) => coerceQueryPredicate(table, filter, schema)),
    {
      after:
        parsed.after &&
        Object.fromEntries(
          Object.entries(parsed.after).map(([column, value]) => {
            const literal = readLiteral({ Literal: value });
            if (!literal) throw unsupportedQueryEncodingError(`after column ${column}`);
            return [column, literal];
          }),
        ),
      limit: readLimitIfPresent(parsed.limit),
      offset: readOffset(parsed.offset),
      orderBy: readRootOrderBy(parsed.order_by ?? parsed.orderBy),
      select: readSelectColumns(parsed.select_columns ?? parsed.select),
      partial: readPartialSelects(parsed.select_columns),
      arraySubqueries: readQueryArraySubqueries(parsed.array_subqueries, table, schema),
    },
  );
}

function unsupportedQueryEncodingError(context?: string): Error {
  const suffix = context ? ` (${context})` : "";
  return new Error(`Native runtime cannot encode this query shape${suffix}.`);
}

function coerceQueryPredicate(
  table: string,
  filter: QueryPredicate,
  schema: WasmSchema,
): QueryPredicate {
  if (filter.op === "All" || filter.op === "Any") {
    return {
      op: filter.op,
      predicates: filter.predicates.map((predicate) =>
        coerceQueryPredicate(table, predicate, schema),
      ),
    };
  }
  if (filter.op === "Not") {
    return {
      op: "Not",
      predicate: coerceQueryPredicate(table, filter.predicate, schema),
    };
  }
  if (isHistoryTable(table) && "column" in filter) {
    if (filter.column === "$transactionId") {
      throw new Error("History $transactionId predicates do not accept user-provided values");
    }
    if (filter.column === "$acceptedAt") {
      if (filter.op === "In") {
        return {
          op: "Any",
          predicates: filter.values.map((value) =>
            coerceQueryPredicate(table, { column: filter.column, op: "Eq", value }, schema),
          ),
        };
      }
      if (isQueryPredicateCmp(filter)) {
        const value = coerceQueryLiteral(table, filter.column, filter.value, schema);
        if (value.type !== "Timestamp" || !Number.isSafeInteger(value.value)) {
          throw new Error(
            "History $acceptedAt predicates require a valid Date or integer milliseconds",
          );
        }
        const lower = BigInt(value.value) << 18n;
        const upper = lower + (1n << 18n) - 1n;
        const bound = (op: "Gt" | "Gte" | "Lt" | "Lte", boundary: bigint): QueryPredicate => {
          if (boundary < 0n || boundary > (1n << 64n) - 1n) {
            const matches =
              boundary < 0n ? op === "Gt" || op === "Gte" : op === "Lt" || op === "Lte";
            return { op: matches ? "All" : "Any", predicates: [] };
          }
          return {
            column: filter.column,
            op,
            value: { type: "U64", value: boundary },
          };
        };
        switch (filter.op) {
          case "Eq":
            return {
              op: "All",
              predicates: [bound("Gte", lower), bound("Lte", upper)],
            };
          case "Ne":
            return {
              op: "Not",
              predicate: {
                op: "All",
                predicates: [bound("Gte", lower), bound("Lte", upper)],
              },
            };
          case "Gt":
            return bound("Gt", upper);
          case "Gte":
            return bound("Gte", lower);
          case "Lt":
            return bound("Lt", lower);
          case "Lte":
            return bound("Lte", upper);
        }
      }
    }
  }
  if (filter.op === "In") {
    const columnType =
      filter.column === "id"
        ? ({ type: "Uuid" } as const)
        : resolveQueryTable(schema, table)?.columns.find((entry) => entry.name === filter.column)
            ?.column_type;
    if (columnType?.type === "Array") {
      return {
        op: "Any",
        predicates: filter.values.map((value) =>
          value.type === "Array"
            ? {
                column: filter.column,
                op: "Eq",
                value: coerceQueryLiteral(table, filter.column, value, schema),
              }
            : {
                column: filter.column,
                op: "Contains",
                value: coerceLiteralForColumnType(value, columnType.element, false),
              },
        ),
      };
    }
    return {
      ...filter,
      values: filter.values.map((value) => coerceQueryLiteral(table, filter.column, value, schema)),
    };
  }
  if (filter.op === "Contains") {
    const columnType =
      filter.column === "id"
        ? ({ type: "Uuid" } as const)
        : resolveQueryTable(schema, table)?.columns.find((entry) => entry.name === filter.column)
            ?.column_type;
    return {
      ...filter,
      value:
        columnType?.type === "Array"
          ? coerceLiteralForColumnType(filter.value, columnType.element, false)
          : coerceQueryLiteral(table, filter.column, filter.value, schema),
    };
  }
  if (filter.op === "IsNull" || filter.op === "IsNotNull") return filter;
  // The engine refuses a non-text column when it prepares the query.
  if (filter.op === "StartsWith" || filter.op === "EndsWith") {
    return { ...filter, value: coerceQueryLiteral(table, filter.column, filter.value, schema) };
  }
  if (isQueryPredicateCmp(filter)) {
    return {
      ...filter,
      value: coerceQueryLiteral(table, filter.column, filter.value, schema),
    };
  }
  throw new Error(`unsupported query predicate ${JSON.stringify(filter)}`);
}

function isQueryPredicateCmp(
  predicate: QueryPredicate,
): predicate is Extract<QueryPredicate, { op: QueryPredicateOp }> {
  return (
    predicate.op === "Eq" ||
    predicate.op === "Ne" ||
    predicate.op === "Gt" ||
    predicate.op === "Gte" ||
    predicate.op === "Lt" ||
    predicate.op === "Lte"
  );
}

/** The typed partial projections of `select_columns`: the parts the engine reads. */
function readPartialSelects(value: unknown): QueryPartialSelect[] {
  if (!Array.isArray(value)) return [];
  const partial: QueryPartialSelect[] = [];
  for (const entry of value) {
    if (!entry || typeof entry !== "object") continue;
    const projection = entry as {
      kind?: unknown;
      column: string;
      from?: unknown;
      to?: unknown;
      at?: unknown;
    };
    if (projection.kind === "json_pointer") {
      if (typeof projection.at !== "string") throw unsupportedQueryEncodingError("select_columns");
      partial.push({
        column: projection.column,
        kind: "json_pointer",
        at: projection.at,
      });
    } else if (
      projection.kind === "bytes" ||
      projection.kind === "text_utf16" ||
      projection.kind === "text_utf8"
    ) {
      if (typeof projection.from !== "number" || typeof projection.to !== "number") {
        throw unsupportedQueryEncodingError("select_columns");
      }
      partial.push({
        column: projection.column,
        kind: projection.kind,
        from: projection.from,
        to: projection.to,
      });
    }
  }
  return partial;
}

function readSelectColumns(value: unknown): string[] | undefined {
  if (value == null) return undefined;
  if (!Array.isArray(value)) throw unsupportedQueryEncodingError();
  const columns: string[] = [];
  for (const entry of value) {
    if (typeof entry === "string") {
      columns.push(entry);
      continue;
    }
    if (
      !entry ||
      typeof entry !== "object" ||
      typeof (entry as { column?: unknown }).column !== "string"
    ) {
      throw unsupportedQueryEncodingError();
    }
    const projection = entry as { kind?: unknown; column: string };
    if (
      projection.kind !== "full" &&
      projection.kind !== "bytes" &&
      projection.kind !== "text_utf16" &&
      projection.kind !== "text_utf8" &&
      projection.kind !== "json_pointer"
    ) {
      throw unsupportedQueryEncodingError();
    }
    columns.push(projection.column);
  }
  return columns;
}

function readRootOrderBy(value: unknown): QueryOrder[] {
  if (value == null) return [];
  if (!Array.isArray(value)) throw unsupportedQueryEncodingError("order_by");
  return value.map((entry) => {
    if (Array.isArray(entry) && entry.length === 2 && typeof entry[0] === "string") {
      if (entry[1] !== "asc" && entry[1] !== "desc") {
        throw unsupportedQueryEncodingError("order_by");
      }
      return {
        column: entry[0],
        direction: entry[1] === "asc" ? "Asc" : "Desc",
      };
    }
    if (!entry || typeof entry !== "object") {
      throw unsupportedQueryEncodingError("order_by");
    }
    const record = entry as { column?: unknown; direction?: unknown };
    if (typeof record.column !== "string") {
      throw unsupportedQueryEncodingError("order_by");
    }
    if (record.direction !== "Asc" && record.direction !== "Desc") {
      throw unsupportedQueryEncodingError("order_by");
    }
    return { column: record.column, direction: record.direction };
  });
}

function readQueryArraySubqueries(
  value: unknown,
  parentTable: string,
  schema: WasmSchema,
): QueryArraySubquery[] | undefined {
  if (value == null) return undefined;
  if (!Array.isArray(value)) throw unsupportedQueryEncodingError("array_subqueries");
  return value.map((entry) => readQueryArraySubquery(entry, parentTable, schema));
}

function readQueryArraySubquery(
  value: unknown,
  parentTable: string,
  schema: WasmSchema,
): QueryArraySubquery {
  if (!value || typeof value !== "object") throw unsupportedQueryEncodingError("array_subqueries");
  const record = value as {
    column_name?: unknown;
    table?: unknown;
    inner_column?: unknown;
    outer_column?: unknown;
    filters?: unknown;
    joins?: unknown;
    select_columns?: unknown;
    order_by?: unknown;
    limit?: unknown;
    offset?: unknown;
    requirement?: unknown;
    nested_arrays?: unknown;
  };
  if (
    typeof record.column_name !== "string" ||
    typeof record.table !== "string" ||
    typeof record.inner_column !== "string" ||
    typeof record.outer_column !== "string"
  ) {
    throw unsupportedQueryEncodingError("array_subqueries");
  }
  if (Array.isArray(record.joins) && record.joins.length > 0) {
    throw unsupportedQueryEncodingError("array_subqueries.joins");
  }
  const filters = readArraySubqueryFilters(record.filters, record.table, schema);
  const select = readSelectColumns(record.select_columns);
  const orderBy = readArraySubqueryOrder(record.order_by);
  const nestedArrays = readQueryArraySubqueries(record.nested_arrays, record.table, schema) ?? [];
  return {
    columnName: record.column_name,
    table: record.table,
    innerColumn: record.inner_column,
    outerColumn: stripParentQualifier(record.outer_column, parentTable),
    filters,
    select,
    orderBy,
    limit: record.limit == null ? null : readLimit(record.limit),
    offset: readOffset(record.offset),
    requirement: readArraySubqueryRequirement(record.requirement),
    nestedArrays,
  };
}

function readArraySubqueryFilters(
  value: unknown,
  table: string,
  schema: WasmSchema,
): QueryPredicate[] {
  if (value == null) return [];
  if (!Array.isArray(value)) throw unsupportedQueryEncodingError("array_subqueries.filters");
  const filters: QueryPredicate[] = [];
  for (const entry of value) {
    const next = arraySubqueryFilterToPredicates(entry);
    if (!next) throw unsupportedQueryEncodingError("array_subqueries.filters");
    filters.push(...next.map((filter) => coerceQueryPredicate(table, filter, schema)));
  }
  return filters;
}

function arraySubqueryFilterToPredicates(value: unknown): QueryPredicate[] | null {
  const canonical = predicateToFilterTree(value);
  if (canonical) return [canonical];
  if (!value || typeof value !== "object") return null;
  const record = value as Record<string, unknown>;
  for (const [key, op] of [
    ["Eq", "Eq"],
    ["Ne", "Ne"],
    ["Gt", "Gt"],
    ["Ge", "Gte"],
    ["Lt", "Lt"],
    ["Le", "Lte"],
  ] as const) {
    const entry = record[key];
    if (entry && typeof entry === "object") {
      const { column, value: literal } = entry as {
        column?: unknown;
        value?: unknown;
      };
      return typeof column === "string"
        ? [{ column, op, value: valueToQueryLiteral(literal) }]
        : null;
    }
  }
  const isNull = record.IsNull;
  if (isNull && typeof isNull === "object") {
    const column = (isNull as { column?: unknown }).column;
    return typeof column === "string" ? [{ column, op: "IsNull" }] : null;
  }
  const isNotNull = record.IsNotNull;
  if (isNotNull && typeof isNotNull === "object") {
    const column = (isNotNull as { column?: unknown }).column;
    return typeof column === "string" ? [{ column, op: "IsNotNull" }] : null;
  }
  const contains = record.Contains;
  if (contains && typeof contains === "object") {
    const { column, value: literal } = contains as {
      column?: unknown;
      value?: unknown;
    };
    return typeof column === "string"
      ? [{ column, op: "Contains", value: valueToQueryLiteral(literal) }]
      : null;
  }
  return null;
}

function readArraySubqueryOrder(value: unknown): QueryOrder[] {
  if (value == null) return [];
  if (!Array.isArray(value)) throw unsupportedQueryEncodingError("array_subqueries.order_by");
  return value.map((entry) => {
    if (!Array.isArray(entry) || entry.length !== 2 || typeof entry[0] !== "string") {
      throw unsupportedQueryEncodingError("array_subqueries.order_by");
    }
    if (entry[1] !== "Ascending" && entry[1] !== "Descending") {
      throw unsupportedQueryEncodingError("array_subqueries.order_by");
    }
    return {
      column: entry[0],
      direction: entry[1] === "Ascending" ? "Asc" : "Desc",
    };
  });
}

function readArraySubqueryRequirement(value: unknown): QueryArraySubquery["requirement"] {
  if (value == null || value === "Optional") return "Optional";
  if (value === "AtLeastOne" || value === "MatchCorrelationCardinality") return value;
  throw unsupportedQueryEncodingError("array_subqueries.requirement");
}

function stripParentQualifier(column: string, parentTable: string): string {
  const prefix = `${parentTable}.`;
  return column.startsWith(prefix) ? column.slice(prefix.length) : column;
}

function coerceQueryLiteral(
  table: string,
  column: string,
  value: QueryLiteral,
  schema: WasmSchema,
): QueryLiteral {
  const columnType =
    column === "id"
      ? ({ type: "Uuid" } as const)
      : (magicColumnType(column) ??
        resolveQueryTable(schema, table)?.columns.find((entry) => entry.name === column)
          ?.column_type);
  if (columnType?.type === "Bytea" && value.type === "Array") {
    return {
      type: "Bytea",
      value: Uint8Array.from(value.value.map(readByteLiteral)),
    };
  }
  if (value.type === "Array") {
    const elementType =
      column === "id"
        ? { type: "Uuid" as const }
        : resolveQueryTable(schema, table)?.columns.find((entry) => entry.name === column)
            ?.column_type;
    const elementColumnType = elementType?.type === "Array" ? elementType.element : elementType;
    return {
      type: "Array",
      value: value.value.map((entry) =>
        coerceLiteralForColumnType(entry, elementColumnType, false),
      ),
    };
  }
  const coerced = coerceLiteralForColumnType(value, columnType, true);
  return coerced;
}

function coerceLiteralForColumnType(
  value: QueryLiteral,
  columnType: ColumnType | undefined,
  allowNullable: boolean,
): QueryLiteral {
  if (value.type === "Nullable") {
    return allowNullable && value.value
      ? {
          type: "Nullable",
          value: coerceLiteralForColumnType(value.value, columnType, false),
        }
      : value;
  }
  if (columnType?.type === "Uuid" && value.type === "Text" && isUuidString(value.value)) {
    return { type: "Uuid", value: value.value };
  }
  if (columnType?.type === "Text" && value.type === "Uuid") {
    return { type: "Text", value: value.value };
  }
  if (columnType?.type === "Double" && value.type === "Integer") {
    return { type: "Double", value: value.value };
  }
  if (columnType?.type === "BigInt" && value.type === "Integer") {
    return {
      type: "BigInt",
      value: exactSignedI64(value.value, "BigInt value"),
    };
  }
  if (columnType?.type === "Timestamp" && value.type === "Integer") {
    return { type: "Timestamp", value: value.value };
  }
  if (columnType?.type === "Timestamp" && value.type === "Text") {
    const time = Date.parse(value.value);
    if (Number.isFinite(time)) {
      return { type: "Timestamp", value: time };
    }
  }
  if (columnType?.type === "Bytea" && value.type === "Array") {
    return {
      type: "Bytea",
      value: Uint8Array.from(value.value.map(readByteLiteral)),
    };
  }
  if (columnType?.type === "Array" && value.type === "Array") {
    return {
      type: "Array",
      value: value.value.map((entry) =>
        coerceLiteralForColumnType(entry, columnType.element, false),
      ),
    };
  }
  return value;
}

function readByteLiteral(value: QueryLiteral): number {
  if (value.type !== "Integer" || value.value < 0 || value.value > 255) {
    throw new Error("Bytea values must contain integers in range 0..255");
  }
  return value.value;
}

function readFlatConditions(conditions: unknown): QueryPredicate[] | null {
  if (conditions == null) return [];
  if (!Array.isArray(conditions)) return null;
  const predicates: QueryPredicate[] = [];
  for (const condition of conditions) {
    if (!condition || typeof condition !== "object") return null;
    const canonical = predicateToFilterTree(condition);
    if (canonical) {
      predicates.push(canonical);
      continue;
    }
    const record = condition as {
      column?: unknown;
      op?: unknown;
      value?: unknown;
    };
    if (typeof record.column !== "string" || typeof record.op !== "string") return null;
    const column = stripColumnQualifier(record.column);
    switch (record.op) {
      case "eq":
        if (record.value === null) {
          predicates.push({ column, op: "IsNull" });
        } else {
          predicates.push({
            column,
            op: "Eq",
            value: valueToQueryLiteral(record.value),
          });
        }
        break;
      case "ne":
        if (record.value === null) {
          predicates.push({ column, op: "IsNotNull" });
        } else {
          predicates.push({
            column,
            op: "Ne",
            value: valueToQueryLiteral(record.value),
          });
        }
        break;
      case "gt":
        predicates.push({
          column,
          op: "Gt",
          value: valueToQueryLiteral(record.value),
        });
        break;
      case "gte":
        predicates.push({
          column,
          op: "Gte",
          value: valueToQueryLiteral(record.value),
        });
        break;
      case "lt":
        predicates.push({
          column,
          op: "Lt",
          value: valueToQueryLiteral(record.value),
        });
        break;
      case "lte":
        predicates.push({
          column,
          op: "Lte",
          value: valueToQueryLiteral(record.value),
        });
        break;
      case "contains":
        predicates.push({
          column,
          op: "Contains",
          value: valueToQueryLiteral(record.value),
        });
        break;
      case "isNull":
        if (typeof record.value !== "boolean") return null;
        predicates.push({ column, op: record.value ? "IsNull" : "IsNotNull" });
        break;
      case "in":
        if (!Array.isArray(record.value)) return null;
        predicates.push({
          column,
          op: "In",
          values: record.value.map(valueToQueryLiteral),
        });
        break;
      default:
        return null;
    }
  }
  return predicates;
}

function predicateToFilters(predicate: unknown): QueryPredicate[] | null {
  if (predicate === "True") return [];
  if (predicate === "False") return [{ column: "id", op: "In", values: [] }];
  if (!predicate || typeof predicate !== "object") return null;
  const record = predicate as Record<string, unknown>;
  if (Array.isArray(record.And)) {
    const filters: QueryPredicate[] = [];
    for (const child of record.And) {
      const childFilters = predicateToFilters(child);
      if (!childFilters) return null;
      filters.push(...childFilters);
    }
    return filters;
  }
  if (Array.isArray(record.Or)) return null;
  if (record.Not) {
    const predicate = predicateToFilterTree(record.Not);
    return predicate ? [{ op: "Not", predicate }] : null;
  }
  const isNull = record.IsNull;
  if (isNull && typeof isNull === "object") {
    const column = readColumnRef((isNull as { column?: unknown }).column);
    return column ? [{ column, op: "IsNull" }] : null;
  }
  const isNotNull = record.IsNotNull;
  if (isNotNull && typeof isNotNull === "object") {
    const column = readColumnRef((isNotNull as { column?: unknown }).column);
    return column ? [{ column, op: "IsNotNull" }] : null;
  }
  const contains = record.Contains;
  if (contains && typeof contains === "object") {
    const containsRecord = contains as { left?: unknown; right?: unknown };
    const column = readColumnRef(containsRecord.left);
    const value = readLiteral(containsRecord.right);
    return column && value ? [{ column, op: "Contains", value }] : null;
  }
  for (const op of ["StartsWith", "EndsWith"] as const) {
    const affix = record[op];
    if (affix && typeof affix === "object") {
      const affixRecord = affix as { left?: unknown; right?: unknown };
      const column = readColumnRef(affixRecord.left);
      const value = readLiteral(affixRecord.right);
      return column && value ? [{ column, op, value }] : null;
    }
  }
  const inPredicate = record.In;
  if (inPredicate && typeof inPredicate === "object") {
    const inRecord = inPredicate as { left?: unknown; values?: unknown };
    const column = readColumnRef(inRecord.left);
    if (!column || !Array.isArray(inRecord.values)) return null;
    const values = inRecord.values.map(readLiteral);
    return values.every((value): value is QueryLiteral => value != null)
      ? [{ column, op: "In", values }]
      : null;
  }
  const cmp = record.Cmp;
  if (!cmp || typeof cmp !== "object") return null;
  const cmpRecord = cmp as { left?: unknown; op?: unknown; right?: unknown };
  const op = readPredicateOp(cmpRecord.op);
  if (!op) return null;
  const column = readColumnRef(cmpRecord.left);
  const value = readLiteral(cmpRecord.right);
  return column && value ? [{ column, op, value }] : null;
}

function predicateToFilterTree(predicate: unknown): QueryPredicate | null {
  if (predicate === "True") return { op: "All", predicates: [] };
  if (predicate === "False") return { op: "Any", predicates: [] };
  if (!predicate || typeof predicate !== "object") return null;
  const record = predicate as Record<string, unknown>;
  if (Array.isArray(record.And) || Array.isArray(record.Or)) {
    const op = Array.isArray(record.And) ? "All" : "Any";
    const children = (record.And ?? record.Or) as unknown[];
    const predicates = children.map(predicateToFilterTree);
    return predicates.every((child): child is QueryPredicate => child !== null)
      ? { op, predicates }
      : null;
  }
  if (record.Not) {
    const predicate = predicateToFilterTree(record.Not);
    return predicate ? { op: "Not", predicate } : null;
  }
  const filters = predicateToFilters(predicate);
  return filters?.length === 1 ? filters[0]! : null;
}

function valueToQueryLiteral(value: unknown): QueryLiteral {
  if (value === null || value === undefined) return { type: "Nullable", value: null };
  if (typeof value === "boolean") return { type: "Boolean", value };
  if (typeof value === "number" && Number.isSafeInteger(value)) return { type: "Integer", value };
  if (typeof value === "number" && Number.isFinite(value)) return { type: "Double", value };
  if (typeof value === "bigint") return { type: "BigInt", value };
  if (typeof value === "string")
    return isUuidString(value) ? { type: "Uuid", value } : { type: "Text", value };
  if (value instanceof Uint8Array) return { type: "Bytea", value };
  if (Array.isArray(value)) return { type: "Array", value: value.map(valueToQueryLiteral) };
  throw unsupportedQueryEncodingError();
}

function readPredicateOp(value: unknown): QueryPredicateOp | null {
  switch (value) {
    case "Eq":
    case "Ne":
    case "Gt":
    case "Gte":
    case "Lt":
    case "Lte":
      return value;
    case "Ge":
      return "Gte";
    case "Le":
      return "Lte";
    default:
      return null;
  }
}

function readColumnRef(value: unknown): string | null {
  if (!value || typeof value !== "object") return null;
  const column = (value as { column?: unknown }).column;
  if (typeof column !== "string") return null;
  return stripColumnQualifier(column);
}

function readLiteral(value: unknown): QueryLiteral | null {
  if (!value || typeof value !== "object" || !("Literal" in value)) return null;
  const literal = (value as { Literal?: unknown }).Literal;
  if (!literal || typeof literal !== "object") return null;
  const record = literal as { type?: unknown; value?: unknown };
  if (record.type === "Boolean" && typeof record.value === "boolean") {
    return { type: "Boolean", value: record.value };
  }
  if (
    record.type === "Integer" &&
    typeof record.value === "number" &&
    Number.isSafeInteger(record.value)
  ) {
    return { type: "Integer", value: record.value };
  }
  if (record.type === "BigInt") {
    if (
      typeof record.value === "string" &&
      record.value.length <= MAX_CANONICAL_SIGNED_I64_LENGTH &&
      CANONICAL_SIGNED_I64_DECIMAL.test(record.value)
    ) {
      try {
        return {
          type: "BigInt",
          value: exactSignedI64(BigInt(record.value), "BigInt value"),
        };
      } catch {
        return null;
      }
    }
    if (
      typeof record.value === "bigint" ||
      (typeof record.value === "number" && Number.isSafeInteger(record.value))
    ) {
      return { type: "BigInt", value: BigInt(record.value) };
    }
  }
  if (
    record.type === "Timestamp" &&
    typeof record.value === "number" &&
    Number.isSafeInteger(record.value)
  ) {
    return { type: "Timestamp", value: record.value };
  }
  if (
    record.type === "Double" &&
    typeof record.value === "number" &&
    Number.isFinite(record.value)
  ) {
    return { type: "Double", value: record.value };
  }
  if (record.type === "Bytea" && Array.isArray(record.value)) {
    return { type: "Bytea", value: Uint8Array.from(record.value.map(Number)) };
  }
  if (record.type === "Null") {
    return { type: "Nullable", value: null };
  }
  if (record.type === "Array" && Array.isArray(record.value)) {
    const values = record.value.map((entry) => readLiteral({ Literal: entry }));
    if (values.every((entry): entry is QueryLiteral => entry != null)) {
      return { type: "Array", value: values };
    }
  }
  if (record.type === "Uuid" && typeof record.value === "string") {
    return { type: "Uuid", value: record.value };
  }
  if ((record.type === "Text" || record.type === "Enum") && typeof record.value === "string") {
    return { type: "Text", value: record.value };
  }
  return null;
}

function readLimit(value: unknown): number {
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) {
    throw new Error("query limit must be a non-negative safe integer");
  }
  return value;
}

function readLimitIfPresent(value: unknown): number | undefined {
  return value == null ? undefined : readLimit(value);
}

function readOffset(value: unknown): number {
  if (value == null) return 0;
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) {
    throw new Error("query offset must be a non-negative safe integer");
  }
  return value;
}

function isUuidString(value: string): boolean {
  return /^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$/.test(
    value,
  );
}

export function encodeCellsForRow(
  definition: { columns: ColumnDescriptor[]; policies?: TablePolicies },
  row: InsertValues,
  table?: string,
): Uint8Array {
  assertRequiredRowColumnsPresent(definition.columns, row, table);
  const columns = definition.columns.filter((column) => Object.hasOwn(row, column.name));
  return encodeCells(columns, (column) => row[column.name], true);
}

export function encodeCellsForStreamingRow(
  definition: { columns: ColumnDescriptor[]; policies?: TablePolicies },
  row: InsertValues,
  streamedColumn: string,
  table?: string,
): Uint8Array {
  assertRequiredRowColumnsPresent(
    definition.columns.filter((column) => column.name !== streamedColumn),
    row,
    table,
  );
  const columns = definition.columns.filter(
    (column) => column.name !== streamedColumn && Object.hasOwn(row, column.name),
  );
  return encodeCells(columns, (column) => row[column.name], true);
}

export function encodeCellsForStreamingPatch(
  definition: { columns: ColumnDescriptor[]; policies?: TablePolicies },
  row: InsertValues,
  streamedColumn: string,
): Uint8Array {
  const columns = definition.columns.filter(
    (column) => column.name !== streamedColumn && Object.hasOwn(row, column.name),
  );
  return encodeCells(columns, (column) => row[column.name], false);
}

export function encodeCellsForPatch(
  definition: { columns: ColumnDescriptor[]; policies?: TablePolicies },
  patch: Record<string, Value>,
): Uint8Array {
  const columns = definition.columns.filter((column) => Object.hasOwn(patch, column.name));
  return encodeCells(columns, (column) => patch[column.name], false);
}

function encodeCells(
  columns: ColumnDescriptor[],
  valueFor: (column: ColumnDescriptor) => Value | undefined,
  requireMissingDefaults: boolean,
): Uint8Array {
  const descriptor = [...columns]
    .sort((left, right) => left.name.localeCompare(right.name))
    .map((column) => ({
      name: column.name,
      valueType: storageColumnValueType(column),
      column,
    }));
  const values = descriptor.map(({ column }) =>
    encodeCellValue(column, valueFor(column), requireMissingDefaults),
  );
  const writer = new PostcardWriter();
  writeDescriptor(writer, descriptor);
  writer.bytes(createRecord(descriptor, values));
  return writer.finish();
}

function assertRequiredRowColumnsPresent(
  columns: ColumnDescriptor[],
  row: InsertValues,
  table?: string,
): void {
  for (const column of columns) {
    const value = row[column.name] ?? column.default;
    if (value && value.type !== "Null") continue;
    if (column.nullable) continue;
    throw new Error(
      table
        ? `encoding error: missing required field \`${column.name}\` on table \`${table}\``
        : `missing required column ${column.name}`,
    );
  }
}

/**
 * Mutation cells deliberately differ from packed rows only when a field is
 * omitted: inserts can leave a server default unresolved, whereas patches
 * never synthesize a missing field. Every present value is encoded by the row
 * codec so scalar tags, arrays, nested rows, nullable values, and sparse
 * carriers have one binary authority.
 */
function encodeCellValue(
  column: ColumnDescriptor,
  value: Value | undefined,
  requireMissingDefaults: boolean,
): Uint8Array {
  const resolved = value;
  if (!resolved) {
    if (column.nullable) return encodeNativeNullValue(storageColumnValueType(column));
    if (requireMissingDefaults && column.default == null) {
      throw new Error(`missing required column ${column.name}`);
    }
    return new Uint8Array();
  }
  return encodeNativeColumnValue(column, resolved);
}

export function readRowBatches(payload: Uint8Array): NativeRowBatch[] {
  return new PostcardReader(payload).readVec(readNativeRowBatch);
}

export function readRelationSnapshot(payload: Uint8Array): NativeRelationSubscriptionSnapshot {
  return readNativeRelationSubscriptionSnapshot(new PostcardReader(payload));
}

export function rowsFromBatches(
  batches: NativeRowBatch[],
  schema: WasmSchema,
  projectedColumns?: readonly ColumnDescriptor[],
  nestedRowCarrier: NestedRowCarrier = "full-record",
): RowState[] {
  const rows: RowState[] = [];
  for (const batch of batches) {
    const fieldPlans = nativeRowFieldPlans(batch, schema, projectedColumns);
    const decodeRecord = createRecordValueDecoder(batch.descriptor);
    for (const row of batch.rows) {
      const values: Value[] = [];
      const valuesByColumn = new Map<string, Value>();

      for (const field of fieldPlans) {
        const value = decodePlannedField(field, decodeRecord, row.raw, nestedRowCarrier);
        valuesByColumn.set(field.name, value);
        if (field.includeInValues) {
          values.push(value);
        }
      }

      rows.push(
        withValuesByColumn(
          {
            table: batch.table,
            id: formatUuid(row.rowId),
            values,
          },
          valuesByColumn,
        ),
      );
    }
  }
  return rows;
}

function nativeRowFieldPlans(
  batch: NativeRowBatch,
  schema: WasmSchema,
  projectedColumns?: readonly ColumnDescriptor[],
): NativeRowFieldPlan[] {
  let cache = nativeRowFieldPlanCache.get(schema);
  if (!cache) {
    cache = new Map();
    nativeRowFieldPlanCache.set(schema, cache);
  }
  const cacheKey = nativeRowFieldPlanCacheKey(batch);
  const cached = projectedColumns ? undefined : cache.get(cacheKey);
  if (cached) return cached;

  const columns = projectedColumns ?? resolveQueryTable(schema, batch.table)?.columns ?? [];
  const columnsByName = new Map(columns.map((column) => [column.name, column]));
  const projectedNames = projectedColumns
    ? new Set(projectedColumns.map((column) => column.name))
    : null;
  const plans: NativeRowFieldPlan[] = [];

  for (let index = 0; index < batch.descriptor.length; index += 1) {
    const field = batch.descriptor[index];
    const fieldName = field && nativeRowDescriptorPublicName(field);
    if (!fieldName) {
      continue;
    }

    const type = magicColumnType(fieldName) ?? columnsByName.get(fieldName)?.column_type;
    plans.push({
      name: fieldName,
      index,
      type,
      storageType: batch.descriptor[index]!.valueType,
      includeInValues:
        !isHiddenIncludeColumn(fieldName) &&
        (!isProvenanceMagicColumn(fieldName) || projectedNames?.has(fieldName) === true),
    });
  }

  if (!projectedColumns) cache.set(cacheKey, plans);
  return plans;
}

export function rowsFromRelationSnapshot(
  snapshot: NativeRelationSubscriptionSnapshot,
  schema: WasmSchema,
  projectedColumns?: readonly ColumnDescriptor[],
  nestedRowCarrier: NestedRowCarrier = "full-record",
): RowState[] {
  const rows = stripRelationSnapshotMetadata(
    rowsFromBatches(snapshot.rows, schema, projectedColumns, nestedRowCarrier),
    schema,
  );
  return rows.slice(0, snapshot.rootCount);
}

const RELATION_SNAPSHOT_METADATA_FIELDS = new Set([
  "table",
  "layer",
  "schema_version",
  "parents",
  "created_by",
  "created_at",
  "updated_by",
  "updated_at",
]);

function stripRelationSnapshotMetadata(rows: RowState[], schema: WasmSchema): RowState[] {
  return rows.map((row) => {
    if (!row.valuesByColumn) return row;
    const schemaColumns = new Set(
      (resolveQueryTable(schema, row.table)?.columns ?? []).map((column) => column.name),
    );
    const valuesByColumn = new Map(row.valuesByColumn);
    const metadataValues = new Set<Value>();
    for (const field of RELATION_SNAPSHOT_METADATA_FIELDS) {
      if (schemaColumns.has(field)) continue;
      const value = valuesByColumn.get(field);
      if (!value) continue;
      metadataValues.add(value);
      valuesByColumn.delete(field);
    }
    if (metadataValues.size === 0) return row;
    return withValuesByColumn(
      {
        ...row,
        values: row.values.filter((value) => !metadataValues.has(value)),
      },
      valuesByColumn,
    );
  });
}

export function decodeSubscriptionDelta(
  delta: NativeSubscriptionDelta,
  schema: WasmSchema,
  reset = false,
  outputColumns: SubscriptionOutputColumns | null = null,
  coalesced = false,
): RuntimeSubscriptionDelta {
  const decodeRows = (
    batches: NativeRowBatch[],
    keys: Uint8Array[],
    indices: number[],
    splices?: NativeSubscriptionDelta["updatedSplices"],
  ) => {
    const rows = rowsFromSubscriptionBatches(batches, schema, outputColumns, "full-record");
    if (rows.length !== keys.length)
      throw new Error("subscription occurrence sidecar length mismatch");
    return rows.flatMap((row, index) => {
      if (outputColumns && row.table !== outputColumns.rootTable) return [];
      const rowSplices = splices?.[index];
      return [
        {
          sourceId: row.id,
          occurrenceKey: keys[index]!,
          index: indices[index]!,
          row: runtimeSubscriptionRow(row, schema, outputColumns),
          ...(rowSplices && rowSplices.length > 0
            ? { splices: runtimeRowSplices(rowSplices, schema, row.table) }
            : {}),
        },
      ];
    });
  };
  return {
    added: decodeRows(delta.added, delta.addedOccurrenceKeys, delta.addedIndices),
    updated: decodeRows(
      delta.updated,
      delta.updatedOccurrenceKeys,
      delta.updatedIndices,
      delta.updatedSplices,
    ),
    removed: delta.removed.flatMap((row, index) =>
      outputColumns && row.table !== outputColumns.rootTable
        ? []
        : [
            {
              sourceId: formatUuid(row.rowId),
              occurrenceKey: delta.removedOccurrenceKeys[index]!,
              index: delta.removedIndices[index]!,
            },
          ],
    ),
    ...(reset ? { reset: true } : {}),
    ...(reset && coalesced ? { reason: "backlog" as const } : {}),
  };
}

/** Convert native splices to each column's public coordinates: UTF-16 for TEXT, bytes for BYTEA. */
function runtimeRowSplices(
  columns: NativeSubscriptionDelta["updatedSplices"][number],
  schema: WasmSchema,
  table: string,
): Record<string, RuntimeValueSplice[]> {
  const descriptors = resolveQueryTable(schema, table)?.columns ?? [];
  const result: Record<string, RuntimeValueSplice[]> = {};
  for (const { column, splices } of columns) {
    const type = descriptors.find((descriptor) => descriptor.name === column)?.column_type.type;
    if (type === "Text") {
      result[column] = splices.map((splice: NativeSplice) => ({
        at: splice.atUtf16,
        delete: splice.deleteUtf16,
        insert: textDecoder.decode(splice.insert),
      }));
    } else if (type === "Bytea") {
      result[column] = splices.map((splice: NativeSplice) => ({
        at: splice.at,
        delete: splice.delete,
        insert: splice.insert,
      }));
    } else {
      throw new Error(
        `subscription splices for column "${column}" of type ${type} are not supported yet`,
      );
    }
  }
  return result;
}

function rowsFromSubscriptionBatches(
  batches: NativeRowBatch[],
  schema: WasmSchema,
  outputColumns: SubscriptionOutputColumns | null,
  nestedRowCarrier: NestedRowCarrier,
): RowState[] {
  return batches.flatMap((batch) =>
    rowsFromBatches(
      [batch],
      schema,
      batch.table === outputColumns?.rootTable ? outputColumns.rootColumns : undefined,
      nestedRowCarrier,
    ),
  );
}

function decodePlannedField(
  field: NativeRowFieldPlan,
  decodeRecord: (raw: Uint8Array, logicalIndex: number) => Uint8Array | null,
  raw: Uint8Array,
  nestedRowCarrier: NestedRowCarrier,
): Value {
  const bytes = decodeRecord(raw, field.index);
  if (bytes == null) return { type: "Null" };
  if (!field.type) return { type: "Bytea", value: bytes };
  try {
    return decodeBytes(field.type, bytes, field.name, field.storageType, nestedRowCarrier);
  } catch (error) {
    throw new Error(
      `${String(error)} while decoding ${field.name} as ${field.type.type} from storage tag ${field.storageType.tag} (${bytes.byteLength} bytes)`,
    );
  }
}

function decodeBytes(
  type: ColumnType,
  bytes: Uint8Array,
  fieldName?: string,
  storageType?: ValueType,
  nestedRowCarrier: NestedRowCarrier = "full-record",
): Value {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  switch (type.type) {
    case "Boolean":
      return { type: "Boolean", value: bytes[0] !== 0 };
    case "Integer":
      return { type: "Integer", value: view.getInt32(0, true) };
    case "BigInt":
      return {
        type: "BigInt",
        value:
          nonNullableStorageType(storageType)?.tag === 3
            ? view.getBigUint64(0, true)
            : view.getBigInt64(0, true),
      };
    case "Double":
      return { type: "Double", value: view.getFloat64(0, true) };
    case "Timestamp":
      return {
        type: "Timestamp",
        // Current-row provenance and ordinary timestamp columns both cross the
        // public binding boundary as Unix milliseconds.
        value: Number(view.getBigUint64(0, true)),
      };
    case "Text":
    case "Json":
    case "Enum":
      if (bytes[0] !== 0) throw new Error("indirect scalar crossed a logical binding boundary");
      return { type: "Text", value: textDecoder.decode(bytes.subarray(1)) };
    case "Uuid":
      return { type: "Uuid", value: formatUuid(bytes) };
    case "Bytea":
      if (bytes[0] !== 0) throw new Error("indirect scalar crossed a logical binding boundary");
      return { type: "Bytea", value: bytes.subarray(1).slice() };
    case "Array":
      return {
        type: "Array",
        value: decodeArrayBytes(
          type.element,
          bytes,
          arrayElementStorageType(storageType),
          nestedRowCarrier,
        ),
      };
    case "Row": {
      const value: Value = {
        type: "Row",
        value: decodeNestedRowBytes(
          type.columns,
          bytes,
          recordStorageDescriptor(storageType),
          nestedRowCarrier,
        ),
      };
      if (fieldName === "$createdBy" || fieldName === "$updatedBy")
        validateStructuredAuthorValue(value);
      return value;
    }
  }
}

function nonNullableStorageType(storageType?: ValueType): ValueType | undefined {
  let current = storageType;
  while (current?.tag === 15) current = current.inner;
  return current;
}

function arrayElementStorageType(storageType?: ValueType): ValueType | undefined {
  const array = nonNullableStorageType(storageType);
  return array?.tag === 14 ? array.inner : undefined;
}

function recordStorageDescriptor(storageType?: ValueType): DescriptorField[] | undefined {
  const record = nonNullableStorageType(storageType);
  return record?.tag === 16 ? record.record : undefined;
}

export type NestedRowCarrier = "full-record" | "keyed-terminal";

export function decodeNestedRowBytes(
  columns: readonly ColumnDescriptor[],
  bytes: Uint8Array,
  descriptor?: DescriptorField[],
  carrier: NestedRowCarrier = "full-record",
): { id?: string; values: Value[]; valuesByColumn?: Map<string, Value> } {
  if (descriptor) {
    const keyed = carrier === "keyed-terminal";
    if (keyed && descriptor[0]?.name !== "row_uuid") {
      throw new Error("keyed terminal nested row descriptor must start with row_uuid");
    }
    if (keyed && bytes.byteLength < 16) throw new Error("terminal nested row is missing its key");
    const payloadDescriptor = keyed ? descriptor.slice(1) : descriptor;
    const payload = keyed ? bytes.subarray(16) : bytes;
    const decodeRecord = createRecordValueDecoder(payloadDescriptor);
    const columnsByName = new Map(columns.map((column) => [column.name, column]));
    const valuesByColumn = new Map<string, Value>();
    let id = keyed ? formatUuid(bytes.subarray(0, 16)) : undefined;
    for (let index = 0; index < payloadDescriptor.length; index += 1) {
      const name = payloadDescriptor[index]?.name;
      if (!name) continue;
      const valueBytes = decodeRecord(payload, index);
      if (!keyed && name === "row_uuid" && valueBytes) {
        id = formatUuid(valueBytes);
        continue;
      }
      const column = columnsByName.get(name);
      if (!column) continue;
      valuesByColumn.set(
        name,
        valueBytes == null
          ? { type: "Null" }
          : decodeBytes(
              column.column_type,
              valueBytes,
              name,
              payloadDescriptor[index]?.valueType,
              carrier,
            ),
      );
    }
    const values = columns.map(
      (column) =>
        valuesByColumn.get(column.name) ??
        (column.column_type.type === "Array"
          ? ({ type: "Array", value: [] } satisfies Value)
          : ({ type: "Null" } satisfies Value)),
    );
    return withValuesByColumn({ id, values }, valuesByColumn);
  }
  if (bytes.byteLength < 5) throw new Error("invalid nested row value");
  const hasId = bytes[0] === 1;
  let offset = 1;
  let id: string | undefined;
  if (hasId) {
    if (bytes.byteLength < 21) throw new Error("invalid nested row id");
    id = formatUuid(bytes.subarray(offset, offset + 16));
    offset += 16;
  }
  const length = readU32Le(bytes, offset);
  offset += 4;
  const raw = bytes.subarray(offset, offset + length);
  if (raw.byteLength !== length) throw new Error("invalid nested row value length");
  return { id, values: decodeNativeRowValues(columns, raw) };
}

function decodeArrayBytes(
  elementType: ColumnType,
  bytes: Uint8Array,
  storageElementType?: ValueType,
  nestedRowCarrier: NestedRowCarrier = "full-record",
): Value[] {
  const elementWidth = nativeFixedValueSize(
    storageElementType ?? storageColumnTypeToValueType(elementType),
  );
  if (elementWidth != null) {
    if (elementWidth === 0) return [];
    if (bytes.length % elementWidth !== 0) {
      throw new Error(`invalid fixed-width array byte length ${bytes.length}`);
    }
    const values: Value[] = [];
    for (let offset = 0; offset < bytes.length; offset += elementWidth) {
      values.push(
        decodeBytes(
          elementType,
          bytes.subarray(offset, offset + elementWidth),
          undefined,
          storageElementType,
          nestedRowCarrier,
        ),
      );
    }
    return values;
  }

  if (bytes.length < 4) {
    throw new Error("invalid variable-width array byte length");
  }

  const length = readU32Le(bytes, 0);
  const offsetTableEnd = 4 + Math.max(0, length - 1) * 4;
  if (offsetTableEnd > bytes.length) {
    throw new Error("invalid variable-width array offset table");
  }

  const values: Value[] = [];
  for (let index = 0; index < length; index += 1) {
    const start = index === 0 ? offsetTableEnd : readU32Le(bytes, 4 + (index - 1) * 4);
    const end = index === length - 1 ? bytes.length : readU32Le(bytes, 4 + index * 4);
    if (start > end || end > bytes.length) {
      throw new Error("invalid variable-width array element offset");
    }
    values.push(
      decodeBytes(
        elementType,
        bytes.subarray(start, end),
        undefined,
        storageElementType,
        nestedRowCarrier,
      ),
    );
  }
  return values;
}

function normalizeSubscriptionChunk(chunk: unknown):
  | {
      type: "delta";
      reset?: boolean;
      coalesced?: boolean;
      delta: NativeSubscriptionDelta;
      terminalOperations?: NativeTerminalOperation[];
      /** The rows left out as undecryptable, as JSON, when they changed. */
      unreadable?: string;
    }
  | {
      type: "rejected";
      reason:
        | { type: "UnsupportedShapeCapability"; detail: string }
        | { type: "ServerFailure"; code: string; errorCode?: string }
        | { type: "InvalidAuthoritySourceClosure"; transition: string }
        | { type: "ShapeRegistrationPendingCatalogueAdmission" };
    }
  | { type: "closed" } {
  if (!chunk || typeof chunk !== "object") throw new Error("expected subscription chunk");
  const record = chunk as {
    type?: unknown;
    delta?: unknown;
    reason?: unknown;
    reset?: unknown;
    coalesced?: unknown;
    terminalOperations?: unknown;
    unreadable?: unknown;
  };
  if (record.type === "closed" || record.type === "Closed") {
    return { type: "closed" };
  }
  if (record.type === "delta" || record.type === "Delta") {
    return {
      type: "delta",
      reset: record.reset === true,
      coalesced: record.coalesced === true,
      delta: readNativeSubscriptionDelta(
        new PostcardReader(assertBytes(record.delta, "subscription delta")),
      ),
      terminalOperations: Array.isArray(record.terminalOperations)
        ? (record.terminalOperations as NativeTerminalOperation[])
        : undefined,
      ...(typeof record.unreadable === "string" ? { unreadable: record.unreadable } : {}),
    };
  }
  if (record.type === "rejected" || record.type === "Rejected") {
    return {
      type: "rejected",
      reason: normalizeSubscriptionRejectionReason(record.reason),
    };
  }
  throw new Error("unknown subscription chunk");
}

function normalizeSubscriptionRejectionReason(
  reason: unknown,
):
  | { type: "UnsupportedShapeCapability"; detail: string }
  | { type: "ServerFailure"; code: string; errorCode?: string }
  | { type: "InvalidAuthoritySourceClosure"; transition: string }
  | { type: "ShapeRegistrationPendingCatalogueAdmission" } {
  if (!reason || typeof reason !== "object") {
    throw new Error("expected subscription rejection reason");
  }
  const record = reason as {
    type?: unknown;
    detail?: unknown;
    code?: unknown;
    errorCode?: unknown;
    transition?: unknown;
  };
  if (record.type === "UnsupportedShapeCapability" && typeof record.detail === "string") {
    return { type: "UnsupportedShapeCapability", detail: record.detail };
  }
  if (record.type === "ShapeRegistrationPendingCatalogueAdmission") {
    return { type: "ShapeRegistrationPendingCatalogueAdmission" };
  }
  // NAPI names the server's reason `code`, WASM `detail`.
  const failure = record.code ?? record.detail;
  if (record.type === "ServerFailure" && typeof failure === "string") {
    // The core error code, when the binding carries it (NAPI and WASM).
    return typeof record.errorCode === "string"
      ? { type: "ServerFailure", code: failure, errorCode: record.errorCode }
      : { type: "ServerFailure", code: failure };
  }
  if (record.type === "InvalidAuthoritySourceClosure" && typeof record.transition === "string") {
    return {
      type: "InvalidAuthoritySourceClosure",
      transition: record.transition,
    };
  }
  throw new Error("unknown subscription rejection reason");
}

function subscriptionRejectionError(
  reason:
    | { type: "UnsupportedShapeCapability"; detail: string }
    | { type: "ServerFailure"; code: string; errorCode?: string }
    | { type: "InvalidAuthoritySourceClosure"; transition: string }
    | { type: "ShapeRegistrationPendingCatalogueAdmission" },
): Error {
  const detail =
    reason.type === "UnsupportedShapeCapability"
      ? reason.detail
      : reason.type === "ServerFailure"
        ? reason.code
        : reason.type === "InvalidAuthoritySourceClosure"
          ? reason.transition
          : "catalogue admission pending";
  const message = `Subscription rejected: ${reason.type}: ${detail}`;
  // A core rejection keeps its code, as a thrown core error does: a
  // refused upstream's `authority_changed` reads as AuthorityChangedError.
  const code = reason.type === "ServerFailure" ? reason.errorCode : undefined;
  if (code === undefined) return new Error(message);
  return upstreamRefusalError({ code, message }) ?? new Error(message);
}

function subscriptionSource(
  subscription: ReadableStream<unknown> | Subscription,
): SubscriptionSource {
  const maybeReadable = subscription as Partial<ReadableStream<unknown>>;
  if (typeof maybeReadable.getReader === "function") {
    const reader = maybeReadable.getReader();
    return {
      pull(ready, failed) {
        void reader
          .read()
          .then(
            (next) =>
              ready(next.done ? { type: "closed" } : { type: "batch", events: [next.value] }),
            failed,
          );
        return undefined;
      },
      close() {
        void reader.cancel().catch(() => {});
      },
    };
  }
  const native = subscription as Subscription;
  return {
    joinPool: native.joinPool ? (pool) => native.joinPool!(pool) : undefined,
    pull() {
      const batch = native.readAll();
      return Array.isArray(batch)
        ? { type: "batch", events: batch }
        : { type: "pending", retryAfterMs: batch.retryAfterMs?.() ?? 0 };
    },
    close() {
      native.close?.();
    },
  };
}

function runtimeSubscriptionRow(
  row: RowState,
  schema: WasmSchema | undefined,
  outputColumns: SubscriptionOutputColumns | null = null,
): WasmRow {
  const physicalColumns =
    outputColumns && row.table === outputColumns.rootTable
      ? outputColumns.rootColumns
      : schema?.[row.table]?.columns;
  const columns = physicalColumns ? logicalStorageColumns(physicalColumns) : undefined;
  if (!columns) {
    throw new Error(`missing schema for subscription row table ${row.table}`);
  }
  const values = valuesForNativeFrame(row, columns).map((value, index) =>
    runtimeSubscriptionValue(value, columns[index]!.column_type),
  );
  return withValuesByColumn({ id: row.id, values }, namedValues(columns, values));
}

function runtimeSubscriptionValue(value: Value, type: ColumnType): Value {
  if (value.type === "Null") return value;
  if (type.type === "Array" && value.type === "Array") {
    return {
      type: "Array",
      value: value.value.map((entry) => runtimeSubscriptionValue(entry, type.element)),
    };
  }
  if (type.type === "Row" && value.type === "Row") {
    return {
      type: "Row",
      value: runtimeSubscriptionNestedRow(value.value, type.columns),
    };
  }
  return value;
}

function runtimeSubscriptionNestedRow(
  row: { id?: string; values: Value[] },
  columns: readonly ColumnDescriptor[],
): { id?: string; values: Value[] } {
  const named = (row as { valuesByColumn?: Map<string, Value> }).valuesByColumn;
  const values = columns.map((column, index) => {
    const value = named?.get(column.name) ?? row.values[index];
    const resolved =
      value ??
      (column.column_type.type === "Array" ? { type: "Array", value: [] } : { type: "Null" });
    return runtimeSubscriptionValue(resolved, column.column_type);
  });
  return withValuesByColumn({ id: row.id, values }, namedValues(columns, values));
}

function valuesForNativeFrame(row: RowState, columns: readonly ColumnDescriptor[]): Value[] {
  if (!row.valuesByColumn) {
    return row.values.slice(0, columns.length);
  }
  const values: Value[] = [];
  values.length = columns.length;
  for (let index = 0; index < columns.length; index += 1) {
    const column = columns[index]!;
    const value =
      row.valuesByColumn.get(column.name) ??
      (column.column_type.type === "Array" ? { type: "Array", value: [] } : { type: "Null" });
    values[index] = value;
  }
  return values;
}

function bytesEqual(left: Uint8Array, right: Uint8Array): boolean {
  if (left.length !== right.length) return false;
  return left.every((byte, index) => byte === right[index]);
}

export function parseUuid(value: string): Uint8Array {
  const bytes = parseUuidBytes(value);
  if (!bytes) throw new Error(`invalid uuid ${value}`);
  return bytes;
}

function readU32Le(bytes: Uint8Array, offset: number): number {
  return (
    bytes[offset]! |
    (bytes[offset + 1]! << 8) |
    (bytes[offset + 2]! << 16) |
    (bytes[offset + 3]! << 24)
  );
}

function sameBytes(left: Uint8Array, right: Uint8Array): boolean {
  return left.length === right.length && left.every((byte, index) => byte === right[index]);
}

function isHiddenIncludeColumn(name: string): boolean {
  return name.startsWith(HIDDEN_INCLUDE_COLUMN_PREFIX);
}

function assertBytes(value: unknown, label: string): Uint8Array {
  if (value instanceof Uint8Array) return value;
  if (Array.isArray(value)) return Uint8Array.from(value);
  throw new Error(`expected ${label} bytes`);
}

function reportAsyncRuntimeError(error: unknown): void {
  queueMicrotask(() => {
    throw error;
  });
}

/** A write's wait for its space's key, ended by the database closing. */
function keyWaitClosed(): EncryptionError {
  return new EncryptionError("closed", "The database closed while a write waited for its key");
}
