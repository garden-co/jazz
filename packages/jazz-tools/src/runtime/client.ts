import { runtimeRandomBytes } from "./runtime-entropy.js";
import { UnsupportedSnapshotError, type SnapshotRef } from "./snapshot-ref.js";
/**
 * JazzClient - High-level TypeScript client for Jazz.
 *
 * Wraps the WASM runtime and provides a clean API for CRUD operations,
 * subscriptions, and sync.
 */

import type { AppContext, Session } from "./context.js";
import type {
  InsertValues,
  RuntimeSubscriptionDelta,
  Value,
  WasmSchema,
} from "../drivers/types.js";
import { normalizeRuntimeSchema } from "../drivers/schema-wire.js";
import type { AuthFailureReason } from "./auth-state.js";
import {
  TRUSTED_RESERVED_SESSION_TOKEN_FIELD,
  resolveClientSessionStateSync,
  trustedReservedSessionToken,
} from "./client-session.js";
import { getTrustedReservedSession, setTrustedReservedSession } from "./db-internal-session.js";
import { authFailureReasonOf, isRenewableAuthFailure } from "./auth-state.js";
import { httpUrlToWs } from "./url.js";
import type { RemoteLinkState } from "./remote-link-state.js";
import type { LinkFailure, LinkStatus, UploadStatus } from "./sync-status.js";
import { toError } from "./util.js";
import { parseUuidBytes } from "./hex.js";
import { cloneRowData } from "./structural-values.js";
import { KeyDeliveryPendingError } from "../encryption/key-delivery-pending.js";

/** @internal Runtime operations bound to the currently executing preparation. */
export type TransactionPreparationIO = Pick<
  JazzClient,
  "queryInternal" | "insertInternal" | "updateInternal" | "upsertInternal" | "restoreInternal"
>;

type RuntimeSerializedSession = Pick<
  Session,
  "account_id" | "issuer" | "user_id" | "claims" | "authMode"
> & {
  [TRUSTED_RESERVED_SESSION_TOKEN_FIELD]?: string;
};

function serializeRuntimeSession(session: Session): RuntimeSerializedSession {
  const token = trustedReservedSessionToken(session);
  return {
    account_id: session.account_id,
    issuer: session.issuer,
    user_id: session.user_id,
    claims: session.claims,
    authMode: session.authMode,
    ...(token ? { [TRUSTED_RESERVED_SESSION_TOKEN_FIELD]: token } : {}),
  };
}

function encodeBranchColumnValue(value: Value): Uint8Array {
  const envelope = (tag: number, payload: Uint8Array): Uint8Array => {
    const encoded = new Uint8Array(2 + payload.length);
    encoded.set([1, tag]); // frozen branch-column codec version and scalar tag
    encoded.set(payload, 2);
    return encoded;
  };
  switch (value.type) {
    case "Integer":
      if (
        !Number.isSafeInteger(value.value) ||
        value.value < -0x80000000 ||
        value.value > 0x7fffffff
      ) {
        throw new Error("branch Integer values must be signed 32-bit integers");
      }
      {
        const payload = new Uint8Array(4);
        new DataView(payload.buffer).setInt32(0, value.value, true);
        return envelope(4, payload); // Value::I32
      }
    case "BigInt": {
      if (typeof value.value === "number" && !Number.isSafeInteger(value.value)) {
        throw new Error("branch BigInt values supplied as numbers must be safe integers");
      }
      const integer = BigInt(value.value);
      if (integer < -(1n << 63n) || integer > (1n << 63n) - 1n) {
        throw new Error("branch BigInt values must be signed 64-bit integers");
      }
      const payload = new Uint8Array(8);
      new DataView(payload.buffer).setBigInt64(0, integer, true);
      return envelope(5, payload); // Value::I64
    }
    case "Uuid": {
      const bytes = parseUuidBytes(value.value);
      if (!bytes) throw new Error(`invalid branch UUID ${value.value}`);
      return envelope(7, bytes); // Value::Uuid
    }
    case "Text": {
      const text = new TextEncoder().encode(value.value);
      const payload = new Uint8Array(1 + text.length);
      payload[0] = 0; // stored-scalar Primitive case
      payload.set(text, 1);
      return envelope(6, payload); // Value::String
    }
    default:
      throw new Error(
        `branch columns currently require Integer, BigInt, Text, or Uuid values; got ${value.type}`,
      );
  }
}

type WireBranchSelector = { values: Record<string, number[]> };
type WireBranchViewBase =
  | { Current: WireBranchSelector }
  | { Snapshot: { branch: WireBranchSelector; snapshot: unknown } };

function encodeBranchSelector(value: BranchSelector): WireBranchSelector {
  return {
    values: Object.fromEntries(
      Object.entries(value.values).map(([name, branchValue]) => [
        name,
        Array.from(encodeBranchColumnValue(branchValue)),
      ]),
    ),
  };
}

function encodeBranchViewBase(base: BranchViewBase | undefined): WireBranchViewBase | undefined {
  return base?.kind === "current"
    ? { Current: encodeBranchSelector(base.branch) }
    : base?.kind === "snapshot"
      ? { Snapshot: { branch: encodeBranchSelector(base.branch), snapshot: base.snapshot } }
      : undefined;
}

export type AuthUpdate =
  | {
      mode: "bearer";
      jwtToken?: string;
      trustedReservedSession?: Session;
    }
  | {
      mode: "cookie";
      cookieSession?: Session;
    };

/**
 * Common interface for the runtime backing `JazzClient`.
 */
export interface Runtime {
  /** @internal The authority's catalogue identity for a table of this schema. */
  tableIdentity?(table: string): string;
  /** @internal The thin runtime cannot resolve the space identity for a member add in a transaction. */
  memberAddRefusal?(table: string): Error;
  /**
   * @internal Runs a write, and again after the space's key is ready when it
   * fails `key-pending` (an encrypted app only).
   */
  retryAfterKey?<T>(operation: () => T): T | Promise<T>;
  /**
   * @internal The Db handed over to a successor: end reads not sent yet with
   * a `RuntimeClosedError` cause, so they ask the successor instead.
   */
  endUnsentReads?(): void;
  /**
   * Wait until every write committed so far reaches `tier`. `throughOutage`
   * keeps the wait pending through outages until a terminal failure.
   * `inFlightStreams` (the drain after the local-first upgrade) first lets
   * streaming writes still sending their value finish, and waits for their
   * writes too, until that signal aborts.
   */
  waitForPendingWrites?(
    tier?: string,
    options?: {
      throughOutage?: boolean;
      inFlightStreams?: AbortSignal;
      signal?: AbortSignal;
      /** Wait as `waitForSync` for this session's writes (none: the runtime's own). */
      sync?: { writeContext?: string | null };
    },
  ): Promise<void>;
  /** @internal Close mutation admission and report the foreground TxTime high-water. */
  quiesceForegroundTxTimeHighWater?(): Promise<bigint>;
  beginTransaction(
    transactionKind: TransactionKind,
    id: OpenTransactionId,
    sessionJson?: string | null,
  ): OpenTransactionId;
  /** Completion may include asynchronous preparation before physical submission. */
  commitTransaction(id: OpenTransactionId): TxId | Promise<TxId>;
  rollbackTransaction(id: OpenTransactionId): Promise<boolean>;
  /**
   * @internal Whether open transaction `id` staged any write; `undefined`
   * when this runtime can't tell (the transaction then commits as asked).
   */
  hasStagedTransactionWrites?(id: OpenTransactionId): boolean | undefined;
  /**
   * @internal Why open transaction `id` can only roll back: an operation in
   * it was refused (a thin runtime's, touching an end-to-end encrypted
   * column), even if the app caught that.
   */
  transactionRefusal?(id: OpenTransactionId): Error | undefined;
  /** Capture behind earlier owner operations without waiting for server acceptance. */
  captureSnapshot?(): Promise<SnapshotRef>;
  /** @internal A thin session's transaction request, served by its backend's client (NAPI). */
  serveThinTransaction?(request: Uint8Array): Promise<Uint8Array>;
  /** @internal End the thin session's open transactions (NAPI). */
  releaseThinTransactions?(): Promise<void>;
  readonly preparationOwner?: object;
  /** @internal Live reachability of the upstream server, for read scheduling only. */
  remoteLinkState?(): RemoteLinkState;
  /** @internal Observe {@link Runtime.remoteLinkState} changes. */
  onRemoteLinkStateChange?(listener: (state: RemoteLinkState) => void, signal: AbortSignal): void;
  /** @internal Report the host's view of the server link to the core read gate. */
  setRemoteLinkHint?(state: RemoteLinkState): void;
  /** @internal The upstream link as the app sees it. */
  upstreamLinkStatus?(): LinkStatus;
  /** @internal This client's uploads: pending, since when, and refusals. */
  uploadStatus?(): UploadStatus;
  /**
   * @internal Ids of `table`'s rows with a write the server has not decided
   * yet, sorted; `null` when this runtime cannot tell.
   */
  pendingUploadRows?(table: string): readonly string[] | null;
  /** @internal The latest link failure this client saw, if any. */
  lastLinkFailure?(): LinkFailure | null;
  /** @internal Observe changes of the link status or the upload status. */
  onSyncStatusChange?(listener: () => void, signal: AbortSignal): void;
  /** @internal Whether a streamed write is still taking in its source. */
  streaming?(): boolean;
  /** @internal Construct a provisional row without staging or accepting a write. */
  previewInsert?(table: string, values: InsertValues, objectId?: string): Row;
  insert(
    table: string,
    values: InsertValues,
    write_context_json?: string | null,
    object_id?: string | null,
  ): InsertResult;
  streamingMutation?(
    mutation: StreamingMutationKind,
    table: string,
    values: InsertValues,
    column: string,
    source: StreamingValueSource,
    write_context_json?: string | null,
    object_id?: string | null,
  ): Promise<StreamingInsertResult>;
  restore(
    table: string,
    object_id: string,
    values: InsertValues,
    write_context_json?: string | null,
  ): InsertResult;
  update(
    table: string,
    object_id: string,
    values: Record<string, Value>,
    write_context_json?: string | null,
  ): MutationResult;
  /** Internal binding entrypoint for the typed page-edit update DSL. */
  updateLargeValues?(
    table: string,
    objectId: string,
    updates: Record<string, Value>,
    descriptors: readonly unknown[],
    writeContextJson?: string | null,
  ): MutationResult;
  upsert(
    table: string,
    object_id: string,
    values: InsertValues,
    write_context_json?: string | null,
  ): MutationResult;
  delete(table: string, object_id: string, write_context_json?: string | null): MutationResult;
  canInsertLocally?(table: string, values: InsertValues, session?: Session): PermissionAdvice;
  canReadLocally?(table: string, objectId: string, session?: Session): PermissionAdvice;
  canUpdateLocally?(
    table: string,
    objectId: string,
    values: Record<string, Value>,
    session?: Session,
  ): PermissionAdvice;
  canDeleteLocally?(table: string, objectId: string, session?: Session): PermissionAdvice;
  requestInsertPermissionAdvice?(
    table: string,
    values: InsertValues,
    session?: Session,
  ): Promise<PermissionAdvice>;
  requestReadPermissionAdvice?(
    table: string,
    objectId: string,
    session?: Session,
  ): Promise<PermissionAdvice>;
  explainReadClauses?(table: string, rows: string[], session: Session): ExplainedRows;
  requestUpdatePermissionAdvice?(
    table: string,
    objectId: string,
    values: Record<string, Value>,
    session?: Session,
  ): Promise<PermissionAdvice>;
  requestDeletePermissionAdvice?(
    table: string,
    objectId: string,
    session?: Session,
  ): Promise<PermissionAdvice>;
  /**
   * Set the one mutation-error callback. Without `includeHandled` it is
   * given only rejections no active wait handled.
   */
  onMutationError(
    callback: (event: MutationErrorEvent) => void,
    options?: MutationErrorListenerOptions,
  ): void;
  waitForTransaction(
    txId: TxId | Promise<TxId>,
    tier: string,
    options?: RuntimeWriteWaitOptions,
  ): Promise<void>;
  query(
    query_json: string,
    session_json?: string | null,
    tier?: string | null,
    options_json?: string | null,
  ): Promise<any>;
  /** `opensWith`: it opens once this resolves, with those options. */
  createSubscription(
    query_json: string,
    session_json?: string | null,
    tier?: string | null,
    options_json?: string | null,
    opensWith?: Promise<string | undefined>,
  ): number;
  /** Install the subscription's callback and start delivery. May only be called once per handle. */
  executeSubscription(
    handle: number,
    onUpdate: (result: RuntimeSubscriptionDelta | Error) => void,
  ): void;
  unsubscribe(handle: number): void;
  close?(): void | Promise<void>;
  /** Abandon a runtime whose backing persistence epoch was invalidated. */
  discard?(): void;
  /** Delete the local store, saying how many unconfirmed writes it dropped when it can. */
  clearClientStorage?(): Promise<{ pendingUploads?: number } | void>;
  /** Whether {@link clearClientStorage} works here (a React Native relay's store). */
  canClearClientStorage?(): boolean;
  /** Connect to a Jazz server over WebSocket (Rust transport). */
  connect(url: string, auth_json: string): void;
  /**
   * Disconnect from the Jazz server and drop the transport handle.
   *
   * Resolves once the runtime has completed the disconnect. For worker-backed
   * runtimes, this includes a round-trip in which the worker performs the
   * disconnect before replying.
   */
  disconnect(options?: { rejectWaiters?: boolean }): Promise<void>;
  /** Native admission owns its upstream independently of a JavaScript URL. */
  nativeUpstreamConfigured?(): boolean;
  /** Push updated auth credentials into the live Rust transport. */
  updateAuth(auth_json: string): void;
  /**
   * The session this client resolved from its credentials, set before it
   * connects and again whenever its auth changes. A runtime that serves
   * only its connection's session (thin) compares calls against it.
   */
  useSession?(session: Session | null): void;
  /** End waits held for a refused credential that nothing will renew. */
  endCredentialWait?(): void;
  /** Register a callback invoked when the Rust transport rejects the JWT. */
  onAuthFailure(callback: (reason: string, message?: string) => void): void;
  /** Register a callback invoked when the server admits this client's link again. */
  onAuthRestored?(callback: () => void): void;
}

/**
 * Advisory result for a permission preflight. `allowed` and `denied` are
 * final only when a trusted-serving authority evaluated the request;
 * `unknown` means that a local replica or unavailable authority cannot decide.
 */
export type PermissionAdvice = "allowed" | "denied" | "unknown";

/**
 * The engine's answer to the Inspector's `explain`: how many clauses the
 * table's read policy has, and for each row found which of them hold.
 */
export interface ExplainedRows {
  clauses: number;
  rows: { id: string; holds: boolean[] }[];
}

declare const openTransactionIdBrand: unique symbol;
declare const txIdBrand: unique symbol;

/** Identity of a mutable transaction. Invalid after commit or rollback. */
export type OpenTransactionId = string & { readonly [openTransactionIdBrand]: true };
/** Immutable identity assigned to a successfully committed transaction. */
export type TxId = string & { readonly [txIdBrand]: true };

/** Generate a coordination-free UUIDv7 identity for a new mutable transaction. */
export function createOpenTransactionId(): OpenTransactionId {
  const bytes = runtimeRandomBytes(16);
  const timestamp = Date.now();
  bytes[0] = Math.floor(timestamp / 2 ** 40) & 0xff;
  bytes[1] = Math.floor(timestamp / 2 ** 32) & 0xff;
  bytes[2] = Math.floor(timestamp / 2 ** 24) & 0xff;
  bytes[3] = Math.floor(timestamp / 2 ** 16) & 0xff;
  bytes[4] = Math.floor(timestamp / 2 ** 8) & 0xff;
  bytes[5] = timestamp & 0xff;
  bytes[6] = (bytes[6]! & 0x0f) | 0x70;
  bytes[8] = (bytes[8]! & 0x3f) | 0x80;
  const hex = [...bytes].map((byte) => byte.toString(16).padStart(2, "0")).join("");
  return hex as OpenTransactionId;
}

/**
 * Authentication configuration for connecting to a Jazz server.
 *
 * Maps directly to the Rust `AuthConfig` struct in `jazz-tools/src/websocket_prelude_auth.rs`.
 * All fields are optional; supply only the ones relevant to your auth mode.
 */
export interface AuthConfig {
  /** JWT bearer token for user authentication. */
  jwt_token?: string;
  /** Backend service secret for server-to-server calls. */
  backend_secret?: string;
  /** Admin secret for privileged sync and `/admin/*` catalogue operations. */
  admin_secret?: string;
  /** Opaque session payload forwarded by a backend proxy. */
  backend_session?: unknown;
  /** The published permissions bundle the session is pinned to. */
  bundle?: string;
}

/**
 * Persistence tier for durability guarantees.
 *
 * - `local`: Persisted in local durable storage
 * - `global`: Authorized and durably accepted by Core
 */
export type DurabilityTier = "local" | "global";
/**
 * Product-facing policy for reads. It deliberately does not change write durability.
 *
 * There are two tiers: `LocalFirst` and `Remote`. A local-first read can also
 * wait a bounded time for the server on its initial load; see
 * {@link QueryExecutionOptions.firstLoadRemoteWaitMs}.
 */
export const ReadTier = {
  /**
   * Cached local knowledge and pending writes; still syncs while connected.
   * Set `firstLoadRemoteWaitMs` to let the initial load wait for the server first.
   */
  LocalFirst: "local-first",
  /** Current remote query scope, without pending local writes; waits offline. */
  Remote: "remote",
} as const;
export type ReadTier = (typeof ReadTier)[keyof typeof ReadTier];

/**
 * @internal A local-first read's server wait in whole milliseconds, or
 * `undefined` when the caller gave none. An explicit `0` stays `0`: it opts
 * out of the client default wait. Throws for a value that is not a
 * non-negative number of milliseconds.
 */
export function normalizeFirstLoadRemoteWaitMs(value: unknown): number | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== "number" || !Number.isFinite(value) || value < 0) {
    throw new Error("firstLoadRemoteWaitMs must be a non-negative number of milliseconds.");
  }
  return Math.floor(value);
}

/**
 * How long a read that names no tier waits for the server on its first load
 * in browsers and React Native, when a server is configured. It never waits
 * offline or after `db.disconnect()`; pass `firstLoadRemoteWaitMs: 0` to show
 * local data at once.
 */
export const DEFAULT_CLIENT_FIRST_LOAD_REMOTE_WAIT_MS = 5_000;

// Keep removed names here solely to provide migration guidance at the public API boundary.
const REMOVED_READ_TIERS: Readonly<Record<string, string>> = {
  edge: 'The "edge" tier was removed. Use ReadTier.Remote ("remote") for server-confirmed reads.',
  "remote-if-possible":
    'The "remote-if-possible" tier was removed. Use ReadTier.LocalFirst with firstLoadRemoteWaitMs, or ReadTier.Remote for server-confirmed reads.',
  "local-first-unless-empty":
    'The "local-first-unless-empty" tier was removed. Use ReadTier.LocalFirst with firstLoadRemoteWaitMs.',
  local:
    'The "local" read tier was removed. Use ReadTier.LocalFirst ("local-first"); write waits keep "local".',
  global:
    'The "global" read tier was removed. Use ReadTier.Remote ("remote"); write waits keep "global".',
  core: 'The "core" read tier was removed. Use ReadTier.Remote ("remote").',
};

/**
 * @internal Throw for anything but a product read tier. Read options accept
 * only `ReadTier.LocalFirst` and `ReadTier.Remote`; removed names get a
 * migration message.
 */
export function rejectRemovedReadTier(tier: unknown): void {
  if (tier === undefined || tier === null || isPublicQueryReadTier(tier)) return;
  const removed = typeof tier === "string" ? REMOVED_READ_TIERS[tier] : undefined;
  throw new Error(
    removed ?? `Unknown read tier ${JSON.stringify(tier)}; expected "local-first" or "remote".`,
  );
}
/**
 * @internal Tiers internal callers may pass: the product tiers and the
 * inspector-only tier that never subscribes upstream.
 */
export type InternalReadTier = ReadTier | "local-only";
/**
 * Whether this query should be shown in the inspector.
 * Useful for helpers and framework internals that create subscriptions
 * but should stay out of the DB inspector.
 * Defaults to `"public"`.
 */
export type QueryVisibility = "public" | "hidden_from_live_query_list";

/** Named values selecting one exact branch-local row coordinate. */
export interface BranchSelector {
  values: Record<string, Value>;
}

/** A live or application-resolved frozen base underneath a branch head. */
type BranchViewBase =
  | { kind: "current"; branch: BranchSelector }
  | { kind: "snapshot"; branch: BranchSelector; snapshot: SnapshotRef };

/** User-facing head-over-base branch view. */
export interface BranchView {
  head: BranchSelector;
  base?: BranchViewBase;
}

/**
 * The read tier and the options only that tier accepts: `tier` discriminates
 * the shape, so a first-load wait on a `ReadTier.Remote` read does not type-check.
 */
export type ReadTierOptions =
  | {
      /**
       * Read tier: {@link ReadTier.LocalFirst} or {@link ReadTier.Remote}.
       *
       * Reads default to local-first in browsers and React Native (with a brief
       * first-load server wait when a server is configured), and without a
       * configured server; other environments with a server default to remote.
       */
      tier?: typeof ReadTier.LocalFirst;
      /**
       * How long the initial load may wait for the server's answer, in
       * milliseconds. A read that names no tier in a browser or React Native
       * with a server defaults to {@link DEFAULT_CLIENT_FIRST_LOAD_REMOTE_WAIT_MS};
       * an explicit `tier: "local-first"` defaults to `0`. `0` shows local
       * data at once.
       *
       * While the client is online (connected, or its connection attempt is still
       * young), a subscription's first callback, or a one-shot read, waits up to
       * this long for the server's answer and then shows it; if the server has not
       * answered in time, it shows the local result. Offline, without a server,
       * or after `db.disconnect()` it never waits. Later changes behave as usual
       * for local-first: local writes show immediately and remote changes as
       * they arrive.
       */
      firstLoadRemoteWaitMs?: number;
    }
  | {
      /** Read tier: `ReadTier.LocalFirst` or `ReadTier.Remote`. */
      tier: typeof ReadTier.Remote;
      /**
       * Only local-first reads wait for the server on their first load; a
       * remote read always waits for the server. Ignored at runtime if given.
       */
      firstLoadRemoteWaitMs?: never;
    };

export type QueryExecutionOptions = ReadTierOptions & {
  /** Admit exact-head history, falling back to an optional live or frozen base. */
  branch?: BranchView;
};

/**
 * Copy the product-facing subset of query options before crossing a public
 * JavaScript boundary.  TypeScript declarations are useful guidance, but a
 * caller can always supply an object through `as any` (or plain JavaScript).
 * In particular, transport propagation and own-write delivery are runtime
 * controls, not product API switches.
 *
 * @internal Db uses the analogous conversion when it lowers typed builders.
 */
export function publicQueryExecutionOptions(
  options?: QueryExecutionOptions,
): QueryExecutionOptions | undefined {
  if (!options) return undefined;
  const candidate = options as { tier?: unknown; branch?: unknown };
  rejectRemovedReadTier(candidate.tier);
  const result: InternalQueryExecutionOptions = {};
  if (isPublicQueryReadTier(candidate.tier)) result.tier = candidate.tier;
  const firstLoadRemoteWaitMs = normalizeFirstLoadRemoteWaitMs(
    (candidate as { firstLoadRemoteWaitMs?: unknown }).firstLoadRemoteWaitMs,
  );
  if (firstLoadRemoteWaitMs !== undefined) result.firstLoadRemoteWaitMs = firstLoadRemoteWaitMs;
  if (candidate.branch !== undefined) result.branch = candidate.branch as BranchView;
  // The runtime ignores a Remote read's wait; the types reject it.
  return result as QueryExecutionOptions;
}

/** @internal `local-only` is deliberately excluded from the product surface. */
export function isPublicQueryReadTier(value: unknown): value is ReadTier {
  return value === ReadTier.LocalFirst || value === ReadTier.Remote;
}

/** @internal Low-level read controls that are not part of the product-facing query API. */
export type InternalQueryExecutionOptions = Omit<QueryExecutionOptions, "tier"> & {
  tier?: InternalReadTier;
  visibility?: QueryVisibility;
  openTransactionId?: OpenTransactionId;
  /** Columns whose updates a subscription also delivers as splices. */
  splices?: readonly string[];
  /** A subscription's backlog limit, in changed rows (see `QueryOptions.backlogRows`). */
  backlogRows?: number;
  /** A one-shot read of the database as it was at this time, in Unix ms (see `QueryOptions.asOf`). */
  asOfMs?: number;
  /** What {@link JazzClient.earlierWrites} gave when the read started; absent: it starts now. */
  after?: EarlierWrites | null;
};

export interface ResolvedQueryExecutionOptions {
  tier: InternalReadTier;
  /** Server wait of a local-first read; absent when it does not wait. */
  firstLoadRemoteWaitMs?: number;
  visibility: QueryVisibility;
  branch?: BranchView;
  splices?: readonly string[];
  backlogRows?: number;
  asOfMs?: number;
}

type ResolvedInternalQueryExecutionOptions = ResolvedQueryExecutionOptions & {
  openTransactionId?: OpenTransactionId;
};

interface TimestampOverrideOptions {
  updatedAt?: number;
}

/**
 * Selects the transaction semantics used for grouped writes.
 *
 * - `mergeable`: eventually-consistent writes that merge with concurrent writes.
 * - `serializable`: serializable writes that are validated as one unit by the authority.
 */
export type TransactionKind = "mergeable" | "serializable";

export type TransactionFate =
  | {
      kind: "missing";
      transactionId: TxId;
    }
  | {
      kind: "rejected";
      transactionId: TxId;
      code: string;
      reason: string;
    }
  | {
      kind: "accepted";
      transactionId: TxId;
      confirmedTier: DurabilityTier;
    };

export interface LocalTransactionRecord {
  transactionId: TxId;
  kind: TransactionKind;
  sealed: boolean;
  latestSettlement: TransactionFate;
  encodedRecord?: Uint8Array;
}

/** A row a rejected transaction wrote: its table and row id. */
export interface RejectedRow {
  table: string;
  id: string;
}

/**
 * A rejected write emitted by {@link JazzClient.onMutationError}.
 *
 * By default the event is a fallback for writes whose rejection was not
 * handled by an active {@link WriteHandle.wait} call. A listener registered
 * with `{ includeHandled: true }` also receives those, with `handled: true`.
 */
export interface MutationErrorEvent {
  code: string;
  reason: string;
  /**
   * For a policy refusal (`code: "permission_denied"`), what the policy
   * check said: the table, the operation and the check that refused it,
   * e.g. ``UPDATE policy (WITH CHECK) denied the new row in `todos` ``, or
   * why no policy ran (e.g. an anonymous writer); its wording may change.
   * It never includes a policy's conditions or anything read from rows the
   * writer may not read. A refused delete reads the same whether or not the
   * row exists. Meant for logs and diagnostics; match on `code`, not on it.
   */
  detail?: string;
  /**
   * The rows the rejected transaction wrote (the writer's own), once each.
   * Empty when the runtime can't tell, for example for a write refused
   * locally before it got a row id.
   */
  rows?: RejectedRow[];
  /**
   * Whether an active {@link WriteHandle.wait} already reported this
   * rejection to its caller. Only listeners registered with
   * `{ includeHandled: true }` receive events where it is `true`.
   */
  handled?: boolean;
  transaction: LocalTransactionRecord;
}

/** Options of `onMutationError`. */
export interface MutationErrorListenerOptions {
  /**
   * Also receive rejections an active {@link WriteHandle.wait} handled,
   * marked `handled: true`: for tracing every rejection, not only the
   * unhandled ones. Default `false`.
   */
  includeHandled?: boolean;
}

export interface InsertOptions extends TimestampOverrideOptions {
  id?: string;
  branch?: BranchSelector;
  addCreatorAsMember?: boolean;
}

export interface UpdateOptions extends TimestampOverrideOptions {
  branch?: BranchView;
}

export interface DeleteOptions extends TimestampOverrideOptions {
  branch?: BranchView;
}

export interface RestoreOptions extends TimestampOverrideOptions {
  branch?: BranchSelector;
}

/**
 * Query row result.
 */
export interface Row {
  id: string;
  values: Value[];
}

export type WriteReceipt =
  | { readonly kind: "committed"; readonly txId: TxId | Promise<TxId> }
  | { readonly kind: "staged"; readonly openTransactionId: OpenTransactionId };

export type InsertResult = Row & WriteReceipt;
export type StreamingValueChunk = Uint8Array | string;
export type StreamingValueSource =
  | ReadableStream<StreamingValueChunk>
  | AsyncIterable<StreamingValueChunk>;
export type StreamingInsertResult = { id: string } & WriteReceipt;
export type StreamingMutationKind = "insert" | "update" | "upsert";
export type MutationResult = WriteReceipt;

interface WriteContextPayload {
  session?: Session;
  attribution?: string;
  updated_at?: number;
  addCreatorAsMember?: boolean;
  transaction_id?: string;
  target_branch_name?: string;
  branch_view?: { head: WireBranchSelector; base?: WireBranchViewBase };
}

/**
 * Subscription callback type.
 *
 * The function form is retained for compatibility. Prefer
 * {@link SubscriptionCallbacks} so terminal failures are handled explicitly;
 * otherwise they are reported to `console.error`.
 */
export type SubscriptionCallback = (delta: RuntimeSubscriptionDelta) => void;
export interface SubscriptionCallbacks {
  /** Called for each native subscription delta. */
  onUpdate: SubscriptionCallback;
  /** Called once when the native subscription or update callback fails. */
  onError?: (error: Error) => void;
}

export interface ConnectRuntimeOptions {
  onAuthFailure?: (reason: AuthFailureReason, message?: string) => void;
  /** The server admitted this client's link (again), so an earlier refusal no longer holds. */
  onAuthRestored?: () => void;
}

type QueryExecutionDefaultsContext = {
  serverUrl?: string;
  /** See {@link AppContext.localFirstWaitsMs}. */
  localFirstWaitsMs?: number;
};

/**
 * @internal How a client whose connection has to wait its turn gets one: the
 * users a backend acts for share a limited number of connections.
 */
export interface ConnectionTurn {
  /**
   * Resolves once the connection may be used; `undefined` when nothing has to
   * wait. `patient`: without a time limit.
   */
  admission(options?: { signal?: AbortSignal; patient?: boolean }): Promise<void> | undefined;
  /** Connect when there is a place; `keep`: wait for one, else only if there is one now. */
  request(keep: boolean): void;
}

/** @internal The writes other clients of the same backend made before a read. */
export interface EarlierWrites {
  /**
   * Resolves once the server answered them, accepted or refused, or they no
   * longer hold the read up: a lost connection, or the limit on the wait. It
   * never rejects. `withinMs` is for a read that shows local data after that
   * long, or as soon as its own link is down.
   */
  answered(options: { signal?: AbortSignal; withinMs?: number }): Promise<void>;
}

export function resolveEffectiveQueryExecutionOptions(
  context: QueryExecutionDefaultsContext,
  options?: InternalQueryExecutionOptions,
): ResolvedQueryExecutionOptions {
  const clientRuntime = isBrowserRuntime() || isReactNativeRuntime();
  // A read of the past is the server's: it reads Remote unless told otherwise.
  const tier =
    options?.tier ??
    (options?.asOfMs !== undefined || (context.serverUrl && !clientRuntime)
      ? ReadTier.Remote
      : ReadTier.LocalFirst);
  if (tier !== "local-only") rejectRemovedReadTier(tier);
  // A client read that names no tier is local first, but its first load
  // waits briefly for the server so it does not show a stale or empty cache.
  const defaultWaitMs =
    options?.tier === undefined && context.serverUrl && clientRuntime
      ? DEFAULT_CLIENT_FIRST_LOAD_REMOTE_WAIT_MS
      : context.localFirstWaitsMs;
  const requestedWaitMs =
    tier === ReadTier.LocalFirst
      ? (normalizeFirstLoadRemoteWaitMs(options?.firstLoadRemoteWaitMs) ?? defaultWaitMs)
      : undefined;
  const firstLoadRemoteWaitMs =
    requestedWaitMs !== undefined && requestedWaitMs > 0 ? requestedWaitMs : undefined;
  return {
    tier,
    ...(firstLoadRemoteWaitMs !== undefined ? { firstLoadRemoteWaitMs } : {}),
    visibility: options?.visibility ?? "public",
    branch: options?.branch,
    ...(options?.splices?.length ? { splices: options.splices } : {}),
    ...(options?.backlogRows !== undefined ? { backlogRows: options.backlogRows } : {}),
    ...(options?.asOfMs !== undefined ? { asOfMs: options.asOfMs } : {}),
  };
}

function isBrowserRuntime(): boolean {
  return typeof window !== "undefined" && typeof document !== "undefined";
}

function isReactNativeRuntime(): boolean {
  return typeof navigator !== "undefined" && navigator.product === "ReactNative";
}

function getScheduler(): (task: () => void) => void {
  if ("scheduler" in globalThis) {
    return (task: () => void) => {
      // See: https://developer.mozilla.org/en-US/docs/Web/API/Scheduler/postTask
      // @ts-ignore Scheduler is not yet provided by the dom library
      void globalThis.scheduler.postTask(task, { priority: "user-visible" });
    };
  }

  // Wrap rather than returning queueMicrotask directly: the native function
  // throws "Illegal invocation" when called without globalThis as receiver.
  return (task: () => void) => queueMicrotask(task);
}

function encodeQueryExecutionOptions(
  options: ResolvedInternalQueryExecutionOptions,
): string | undefined {
  const payload: {
    first_load_remote_wait_ms?: number;
    transaction_id?: string;
    splices?: readonly string[];
    backlog_rows?: number;
    as_of_ms?: number;
    read_view?: {
      source: {
        BranchView: {
          head: WireBranchSelector;
          base?:
            | { Current: WireBranchSelector }
            | { Snapshot: { branch: WireBranchSelector; snapshot: unknown } };
        };
      };
    };
  } = {};
  if (options.openTransactionId) {
    payload.transaction_id = options.openTransactionId;
  }
  if (options.firstLoadRemoteWaitMs !== undefined && options.firstLoadRemoteWaitMs > 0) {
    payload.first_load_remote_wait_ms = options.firstLoadRemoteWaitMs;
  }
  if (options.branch) {
    const base = options.branch.base;
    payload.read_view = {
      source: {
        BranchView: {
          head: encodeBranchSelector(options.branch.head),
          base: encodeBranchViewBase(base),
        },
      },
    };
  }

  if (options.splices?.length) payload.splices = options.splices;
  if (options.backlogRows !== undefined) payload.backlog_rows = options.backlogRows;
  if (options.asOfMs !== undefined) payload.as_of_ms = options.asOfMs;

  if (
    !payload.transaction_id &&
    !payload.first_load_remote_wait_ms &&
    !payload.read_view &&
    !payload.splices &&
    payload.backlog_rows === undefined &&
    payload.as_of_ms === undefined
  ) {
    return undefined;
  }

  return JSON.stringify(payload);
}

function committedTxId(result: WriteReceipt): TxId | Promise<TxId> {
  if (result.kind !== "committed") {
    throw new Error(
      `Runtime returned staged transaction ${result.openTransactionId} for an ordinary write`,
    );
  }
  return result.txId;
}

function normalizeUpdatedAt(updatedAt?: number): number | undefined {
  if (updatedAt === undefined) {
    return undefined;
  }
  if (!Number.isFinite(updatedAt) || !Number.isInteger(updatedAt) || updatedAt < 0) {
    throw new Error("Invalid updatedAt override. Expected a non-negative integer.");
  }
  return updatedAt;
}

function rejectionFromRuntimeWaitError(error: unknown): PersistedWriteRejectedError | null {
  if (!error || typeof error !== "object") {
    return null;
  }
  const candidate = error as {
    kind?: unknown;
    transactionId?: unknown;
    code?: unknown;
    reason?: unknown;
  };
  if (candidate.kind !== "rejected") {
    return null;
  }
  if (
    typeof candidate.code !== "string" ||
    typeof candidate.reason !== "string" ||
    typeof candidate.transactionId !== "string"
  ) {
    return null;
  }
  return new PersistedWriteRejectedError(
    candidate.transactionId as TxId,
    candidate.code,
    candidate.reason,
  );
}

/**
 * Error returned when a write fails to be persisted at a given durability tier.
 */
export class PersistedWriteRejectedError extends Error {
  readonly name = "PersistedWriteRejectedError";

  constructor(
    readonly transactionId: TxId,
    readonly code: string,
    readonly reason: string,
  ) {
    super(`Persisted transaction ${transactionId} was rejected (${code}): ${reason}`);
  }
}

/**
 * Error returned when waiting for a write reaches the `timeoutMs` its caller
 * set. The write itself is not rejected: it stays queued and may still be
 * persisted, so retrying it can duplicate it.
 */
export class WriteWaitTimeoutError extends Error {
  readonly name = "WriteWaitTimeoutError";
  readonly code = "timeout";

  constructor(
    readonly tier: DurabilityTier,
    readonly timeoutMs: number,
  ) {
    super(
      `Waiting for the write to reach the ${tier} tier timed out after ${timeoutMs} ms; ` +
        "it is still queued and may yet be persisted",
    );
  }
}

/**
 * A streaming write timed out after publication started. Publication may
 * still complete. Await {@link settled} and check its outcome before retrying.
 */
export class StreamingPublicationTimeoutError extends Error {
  readonly name = "TimeoutError";

  constructor(
    table: string,
    /** The ID of the row being published. */
    readonly rowId: string,
    /** Resolves with the publication receipt or rejects with the publication error. */
    readonly settled: Promise<StreamingInsertResult>,
  ) {
    super(
      `Streaming publication of ${table} row ${rowId} timed out and may still complete. Await error.settled before retrying.`,
    );
  }
}

/** Options for waiting on a write. */
export interface WriteWaitOptions {
  tier: DurabilityTier;
  /**
   * Stop waiting after this many milliseconds with a
   * {@link WriteWaitTimeoutError}. Without it, a wait lasts until the write
   * is persisted or rejected, through any network outage and reconnect.
   */
  timeoutMs?: number;
}

/** Longest delay `setTimeout` honours; longer ones fire at once. */
const MAX_WRITE_WAIT_TIMEOUT_MS = 2_147_483_647;

/** @internal Validate a caller's `timeoutMs` before any wait work starts. */
export function validateWriteWaitTimeout(timeoutMs: unknown): void {
  if (timeoutMs === undefined) return;
  if (
    typeof timeoutMs !== "number" ||
    !Number.isFinite(timeoutMs) ||
    timeoutMs < 0 ||
    timeoutMs > MAX_WRITE_WAIT_TIMEOUT_MS
  ) {
    // Like an unknown tier, a bad timeout must not read as a rejected write.
    throw new TypeError(
      `wait timeoutMs must be a number of milliseconds from 0 to ${MAX_WRITE_WAIT_TIMEOUT_MS}. ` +
        "The write was already applied: do not retry it.",
    );
  }
}

/** Internal wait controls; not part of the public WriteHandle.wait options. */
export interface RuntimeWriteWaitOptions {
  ready?: Promise<void>;
  observeOnly?: boolean;
  /** Ends the wait with `signal.reason`; the write itself is unaffected. */
  signal?: AbortSignal;
}

const writeWaitReadiness = new WeakMap<object, (tier: DurabilityTier) => Promise<void>>();

/** @internal Configure host readiness without delaying native wait registration. */
export function setWriteWaitReadiness<T extends WriteHandle<unknown, unknown>>(
  handle: T,
  ready: (tier: DurabilityTier) => Promise<void>,
): T {
  writeWaitReadiness.set(handle, ready);
  return handle;
}

/**
 * Work a wait at the global tier also waits for once the write reached it:
 * the key delivery to the members an encrypted write added. Given what is
 * left of the wait's `timeoutMs`.
 */
type AfterGlobalWait = (timeoutMs: number | undefined) => Promise<void>;
const afterGlobalWaits = new WeakMap<object, AfterGlobalWait>();

/** @internal A wait at the global tier on `handle` also waits for `then`. */
export function setAfterGlobalWait<T extends WriteHandle<unknown, unknown>>(
  handle: T,
  then: AfterGlobalWait,
): T {
  afterGlobalWaits.set(handle, then);
  return handle;
}

/** Runs the global-tier work `handle` waits for, if any, in what is left of `timeoutMs`. */
async function runAfterGlobalWait(
  handle: WriteHandle<unknown, unknown>,
  started: number,
  timeoutMs: number | undefined,
): Promise<void> {
  const after = afterGlobalWaits.get(handle);
  if (!after) return;
  try {
    await after(timeoutMs === undefined ? undefined : timeoutMs - (Date.now() - started));
  } catch (error) {
    // The write is done: the rejection carries what the wait resolves with.
    if (error instanceof KeyDeliveryPendingError) throw error.withValue(handle.value);
    throw error;
  }
}

/** @internal Give `target` the global-tier work `source` waits for. */
export function copyAfterGlobalWait<T extends WriteHandle<unknown, unknown>>(
  source: object,
  target: T,
): T {
  const then = afterGlobalWaits.get(source);
  if (then) afterGlobalWaits.set(target, then);
  return target;
}

function copyWriteWaitReadiness<T extends WriteHandle<unknown, unknown>>(
  source: object,
  target: T,
): T {
  copyAfterGlobalWait(source, target);
  const ready = writeWaitReadiness.get(source);
  if (ready) writeWaitReadiness.set(target, ready);
  const written = heldBackWrites.get(source);
  if (written) heldBackWrites.set(target, written);
  return target;
}

/** Held-back writes: the handle each returns once it ran, and whether a wait took it. */
const heldBackWrites = new WeakMap<
  object,
  { handle: Promise<WriteHandle<unknown, unknown>>; observed: boolean }
>();

/**
 * @internal `handle` is for a write held back behind earlier ones, which may
 * run on another client than the one `handle` was made with (the local-first
 * one, after waiting for it). Its wait is the wait of the handle `written`
 * resolves to. A failure before the write ran that no wait takes goes to
 * `unobserved`, once.
 */
export function waitAsWritten<T extends WriteHandle<unknown, unknown>>(
  handle: T,
  written: Promise<WriteHandle<unknown, unknown>>,
  unobserved: (error: unknown) => void,
): T {
  const entry = { handle: written, observed: false };
  heldBackWrites.set(handle, entry);
  written.catch((error: unknown) =>
    queueMicrotask(() => {
      if (!entry.observed) unobserved(error);
    }),
  );
  return handle;
}

/** Wait for a held-back write: for it to run, then as the handle it returned. */
async function waitForWritten(
  written: Promise<WriteHandle<unknown, unknown>>,
  tier: DurabilityTier,
  timeoutMs: number | undefined,
): Promise<unknown> {
  if (timeoutMs === undefined) return (await written).wait({ tier });
  const deadline = Date.now() + timeoutMs;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timedOut = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new WriteWaitTimeoutError(tier, timeoutMs)), timeoutMs);
  });
  let handle: WriteHandle<unknown, unknown>;
  try {
    handle = await Promise.race([written, timedOut]);
  } finally {
    clearTimeout(timer);
  }
  return handle.wait({ tier, timeoutMs: Math.max(0, deadline - Date.now()) });
}

/** @internal Validate JavaScript callers before passing a wait tier to the runtime. */
export function resolveWriteWaitTier(tier: unknown): DurabilityTier {
  if (tier === "local" || tier === "global") return tier;
  const message =
    tier === "edge"
      ? 'The "edge" write tier was removed. Use wait({ tier: "global" }) instead.'
      : `Unknown wait tier ${JSON.stringify(tier)}; expected "local" or "global".`;
  // Choosing a wait tier happens after applying the write. Rejecting the wait
  // must not be mistaken for a rejected write and prompt a duplicate insert.
  throw new TypeError(`${message} The write was already applied: do not retry it.`);
}

/**
 * Returned by upsert, update, delete, and transaction operations.
 * Allows waiting for the write to be persisted at a given durability tier.
 */
export class WriteHandle<T = void, WaitResult = void> {
  readonly #client: JazzClient;
  readonly value: T;
  readonly txId: Promise<TxId>;

  constructor(txId: TxId | Promise<TxId>, client: JazzClient, value = undefined as T) {
    this.value = value;
    this.txId = Promise.resolve(txId);
    // Fire-and-forget callers may wait later, or never. Observe rejection now
    // without replacing txId: a later wait must still receive the original error.
    this.txId.catch(() => {});
    this.#client = client;
  }

  /**
   * Wait for the write to be persisted at a given durability tier.
   *
   * Rejects with a {@link PersistedWriteRejectedError} if the write is rejected,
   * or a {@link WriteWaitTimeoutError} once `timeoutMs` passes. Without
   * `timeoutMs`, a Global wait lasts through network outages and reconnects,
   * and while an encrypted write waits on this device for its space's key.
   * After a timeout the write stays queued.
   */
  async wait(options: WriteWaitOptions): Promise<WaitResult> {
    const tier = resolveWriteWaitTier(options.tier);
    validateWriteWaitTimeout(options.timeoutMs);
    const started = Date.now();
    const heldBack = heldBackWrites.get(this);
    let result: WaitResult;
    if (heldBack) {
      heldBack.observed = true;
      result = (await waitForWritten(heldBack.handle, tier, options.timeoutMs)) as WaitResult;
    } else {
      const ready = writeWaitReadiness.get(this)?.(tier);
      result = (await this.#client.waitForTransaction(
        this.txId,
        tier,
        ready,
        options.timeoutMs,
      )) as WaitResult;
    }
    // An encrypted write that added members: the global tier also means
    // their key deliveries settled (see `KeyDeliveryPendingError`).
    if (tier === "global") await runAfterGlobalWait(this, started, options.timeoutMs);
    return result;
  }

  protected client(): JazzClient {
    return this.#client;
  }
}

/**
 * Returned by insert operations and auto-committed transactions.
 * Allows getting the inserted value and waiting for the write
 * to be persisted at a given durability tier.
 */
export class WriteResult<T> extends WriteHandle<T, T> {
  constructor(value: T, txId: TxId | Promise<TxId>, client: JazzClient) {
    super(txId, client, value);
  }

  /**
   * Wait for the write to be persisted at a given durability tier.
   *
   * Rejects with a {@link PersistedWriteRejectedError} if the write is rejected,
   * or a {@link WriteWaitTimeoutError} once `timeoutMs` passes; the write then
   * stays queued. An encrypted write that waits on this device for its space's
   * key reaches the global tier once the server has accepted the row.
   * @returns the inserted row.
   */
  override async wait(options: WriteWaitOptions): Promise<T> {
    await super.wait(options);
    return this.value;
  }

  mapValue<U>(transformValue: (value: T) => U): WriteResult<U> {
    return copyWriteWaitReadiness(
      this,
      new WriteResult(transformValue(this.value), this.txId, this.client()),
    );
  }
}

/**
 * The `txId` of a transaction that wrote nothing: it committed nothing, so
 * it has no transaction id.
 */
export class EmptyTransactionError extends Error {
  readonly name = "EmptyTransactionError";
  readonly code = "empty_transaction";

  constructor() {
    super("This transaction wrote nothing, so it has no transaction id");
  }
}

/**
 * Returned by a `db.transaction(callback)` whose callback wrote nothing: the
 * transaction was rolled back, as there was nothing to commit, so `wait()`
 * resolves at once with the callback's value. It has no transaction id:
 * `txId` rejects.
 */
export class EmptyTransactionWriteResult<T> extends WriteResult<T> {
  constructor(value: T, client: JazzClient) {
    super(value, Promise.reject(new EmptyTransactionError()), client);
  }

  override async wait(options: WriteWaitOptions): Promise<T> {
    resolveWriteWaitTier(options.tier);
    validateWriteWaitTimeout(options.timeoutMs);
    return this.value;
  }

  override mapValue<U>(transformValue: (value: T) => U): WriteResult<U> {
    return new EmptyTransactionWriteResult(transformValue(this.value), this.client());
  }
}

/**
 * Returned by explicitly-committed serializable transactions.
 *
 * Serializable transactions are accepted or rejected by the global authority, so
 * callers do not choose a durability tier when waiting for confirmation.
 */
export class SerializableWriteHandle extends WriteHandle<void> {
  /**
   * Wait for the serializable transaction to be accepted or rejected by the authority.
   *
   * Rejects with a {@link PersistedWriteRejectedError} if the transaction is rejected,
   * or a {@link WriteWaitTimeoutError} once `timeoutMs` passes. Without
   * `timeoutMs`, the wait lasts through network outages and reconnects.
   */
  override async wait(options: { timeoutMs?: number } = {}): Promise<void> {
    validateWriteWaitTimeout(options.timeoutMs);
    const started = Date.now();
    await this.client().waitForSerializableTransaction(this.txId, options.timeoutMs);
    await runAfterGlobalWait(this, started, options.timeoutMs);
  }
}

/**
 * Returned by auto-committed serializable transactions.
 */
export class SerializableWriteResult<T> extends WriteResult<T> {
  /**
   * Wait for the serializable transaction to be accepted or rejected by the authority.
   *
   * Rejects with a {@link PersistedWriteRejectedError} if the transaction is rejected,
   * or a {@link WriteWaitTimeoutError} once `timeoutMs` passes.
   * @returns the callback result.
   */
  override async wait(options: { timeoutMs?: number } = {}): Promise<T> {
    validateWriteWaitTimeout(options.timeoutMs);
    const started = Date.now();
    await this.client().waitForSerializableTransaction(this.txId, options.timeoutMs);
    await runAfterGlobalWait(this, started, options.timeoutMs);
    return this.value;
  }

  override mapValue<U>(transformValue: (value: T) => U): SerializableWriteResult<U> {
    return copyWriteWaitReadiness(
      this,
      new SerializableWriteResult(transformValue(this.value), this.txId, this.client()),
    );
  }
}

/** @internal A prerequisite retained by the transaction until native opening. */
export type TransactionAdmission = () => Promise<void>;

const credentialRenewal = new WeakMap<object, (reason: AuthFailureReason) => boolean>();

/**
 * @internal Tell a client whether something renews its credential after a
 * refusal. Without it, a refusal ends the client's Global waits (#3923).
 */
export function setCredentialRenewal(
  client: object,
  renews: (reason: AuthFailureReason) => boolean,
): void {
  credentialRenewal.set(client, renews);
}

/** @internal Report a refusal that reached the host rather than the client's runtime. */
export function reportCredentialRefusal(client: object, reason: AuthFailureReason): void {
  if (client instanceof JazzClient) client.handleCredentialRefusal(reason);
}

/** @internal Explicit opening path without per-client ambient state. */
export function beginClientTransactionAfter(
  client: JazzClient,
  kind: TransactionKind,
  session: Session | undefined,
  attribution: string | undefined,
  reservedId: OpenTransactionId | undefined,
  prerequisite: TransactionAdmission | undefined,
): OpenTransactionId {
  return client.openTransaction(kind, session, attribution, reservedId, prerequisite);
}

/** @internal Sees a committed write's id and the identity it was made with. */
export type CommittedWriteObserver = (
  txId: TxId,
  session: Session | undefined,
  attribution: string | undefined,
) => void;

/** High-level Jazz client. */
export class JazzClient {
  private readonly transactionPreparations = new Map<
    OpenTransactionId,
    {
      pending?: Promise<void>;
      committing: boolean;
      unopened?: boolean;
      session?: Session;
      attribution?: string;
    }
  >();
  private committedWriteObserver: CommittedWriteObserver | undefined;
  private runtime: Runtime;
  private scheduler: (task: () => void) => void;
  private context: AppContext;
  private resolvedSession: Session | null;
  private shutdownPromise: Promise<void> | null = null;
  private discarded = false;
  private writesRefused: Error | null = null;
  /** Facade-owned subscription releases, fenced against terminal reentrancy. */
  private activeSubscriptionReleases = new Map<number, () => void>();

  /** Ends each live subscription with an error its app hears. */
  private subscriptionEnds = new Map<number, (error: Error) => void>();

  /** @internal End every live subscription with `error`. */
  endSubscriptions(error: Error): void {
    for (const end of [...this.subscriptionEnds.values()]) end(error);
  }

  private registerSubscriptionRelease(handle: number, release: () => void): void {
    this.activeSubscriptionReleases.set(handle, release);
    this.serverDemanded();
  }

  /** Reads at the remote tier under way on this client (see {@link readingFromServer}). */
  private serverReads = 0;
  private readonly serverDemandListeners = new Set<() => void>();
  /** One-shot reads of any tier under way, and those of them past their turn. */
  private reads = 0;
  private admittedReads = 0;
  private turn: ConnectionTurn | undefined;
  /** Set once the client closed with every write decided: what the server refused. */
  private refusedWrites: ReadonlyMap<TxId, Error> | undefined;
  private refusalsForgotten = false;
  /** @internal On a user's client: the writes whose failure a wait reported. */
  readonly reportedWrites = new Set<TxId>();
  /** Writes committed once it was shutting down: the server never decided them. */
  private readonly lateWrites = new Set<TxId>();

  /** @internal Wait for `turn` before work that needs the server. */
  takeTurns(turn: ConnectionTurn): void {
    this.turn = turn;
  }

  private writesBefore: (() => EarlierWrites | undefined) | undefined;

  /** @internal Reads from the server wait for `writes`, those other clients made before them. */
  readAfter(writes: () => EarlierWrites | undefined): void {
    this.writesBefore = writes;
  }

  /**
   * @internal The writes a read that starts now with `options` waits for:
   * `null` when there are none, `undefined` when this client never waits.
   */
  earlierWrites(
    options?: Pick<InternalQueryExecutionOptions, "tier" | "firstLoadRemoteWaitMs">,
  ): EarlierWrites | null | undefined {
    if (!this.writesBefore) return undefined;
    const { tier, firstLoadRemoteWaitMs = 0 } = this.normalizeQueryExecutionOptions(options);
    const waits = tier === ReadTier.Remote || (tier !== "local-only" && firstLoadRemoteWaitMs > 0);
    return (waits && this.writesBefore()) || null;
  }

  /** Waits for `earlier`, and returns `options` with what is left of their time limit. */
  private async afterWrites(
    earlier: EarlierWrites,
    options: ResolvedInternalQueryExecutionOptions,
    signal?: AbortSignal,
  ): Promise<ResolvedInternalQueryExecutionOptions> {
    const { tier, firstLoadRemoteWaitMs } = options;
    if (tier === ReadTier.Remote || firstLoadRemoteWaitMs === undefined) {
      await earlier.answered({ signal });
      return options;
    }
    const started = Date.now();
    await earlier.answered({ signal, withinMs: firstLoadRemoteWaitMs });
    const left = Math.max(0, firstLoadRemoteWaitMs - (Date.now() - started));
    return { ...options, firstLoadRemoteWaitMs: left };
  }

  /** @internal Whether transaction `id` is open: neither committed nor rolled back. */
  hasOpenTransaction(id: OpenTransactionId): boolean {
    const state = this.transactionPreparations.get(id);
    return state !== undefined && !state.committing;
  }

  /**
   * @internal Whether closing this client now would cut off work on it. Its
   * uploads don't count once the server `ended` its session: they can't end.
   */
  busy(ended = false): boolean {
    if (this.reads > 0 || this.working()) return true;
    return !ended && (this.runtime.streaming?.() === true || this.uploading());
  }

  private working(): boolean {
    return (
      this.serverReads > 0 ||
      this.activeSubscriptionReleases.size > 0 ||
      this.transactionPreparations.size > 0
    );
  }

  private uploading(): boolean {
    return (this.runtime.uploadStatus?.().pending ?? 0) > 0;
  }

  /** @internal The work the connection carries now that is hardest to interrupt. */
  carries(ended = false): "writes" | "live reads" | "reads" | "nothing" {
    if (
      this.transactionPreparations.size > 0 ||
      (!ended && (this.runtime.streaming?.() || this.uploading()))
    )
      return "writes";
    if (this.activeSubscriptionReleases.size > 0) return "live reads";
    return this.admittedReads > 0 ? "reads" : "nothing";
  }

  private turnFor(
    { tier, firstLoadRemoteWaitMs }: ResolvedQueryExecutionOptions,
    live?: AbortSignal,
  ): Promise<void> | undefined {
    if (!this.turn || tier === "local-only") return undefined;
    if (tier === ReadTier.Remote || firstLoadRemoteWaitMs !== undefined)
      return this.turn.admission({ signal: live });
    // It shows local data at once: a live one still follows the server.
    if (live) return this.turn.admission({ signal: live, patient: true });
    this.turn.request(false);
    return undefined;
  }

  private async inTurn<T>(work: () => Promise<T>): Promise<T> {
    const earlier = this.writesBefore?.();
    if (!this.turn && !earlier) return work();
    const ended = this.readingFromServer();
    try {
      await this.turn?.admission();
      await earlier?.answered({});
      this.admittedReads++;
      try {
        return await work();
      } finally {
        this.admittedReads--;
      }
    } finally {
      ended();
    }
  }

  /**
   * @internal Shut down a client whose every write the server decided:
   * waits on those writes still answer, with `refused` for those it refused.
   * `forgotten`: it refused more, so one not among them has no known answer.
   */
  async retire(refused: ReadonlyMap<TxId, Error>, forgotten = false): Promise<void> {
    this.refusedWrites = refused;
    this.refusalsForgotten = forgotten;
    await this.shutdown();
  }

  /**
   * @internal Whether work on this client needs its server now: a live
   * subscription, a transaction not yet committed or rolled back, a
   * committed write the server hasn't accepted or rejected yet, or a read at
   * the remote tier under way. A backend's link to a core that wakes on
   * demand (`vercel()`) reconnects only while this holds.
   */
  needsServer(): boolean {
    return this.working() || this.uploading();
  }

  /**
   * @internal Call `listener`, synchronously, whenever work starts that
   * needs the server: a remote read, a subscription, a transaction or a
   * write. It runs before that work waits for the connection, so a link
   * that went idle reconnects in time for it. Returns an unsubscribe.
   */
  onServerDemand(listener: () => void): () => void {
    this.serverDemandListeners.add(listener);
    return () => {
      this.serverDemandListeners.delete(listener);
    };
  }

  private serverDemanded(): void {
    for (const listener of [...this.serverDemandListeners]) {
      try {
        listener();
      } catch (error) {
        console.error("Jazz server demand listener failed", error);
      }
    }
  }

  /**
   * @internal A read at the remote tier starts: it counts toward
   * {@link needsServer} until the returned callback says it ended.
   */
  readingFromServer(): () => void {
    this.serverReads++;
    this.serverDemanded();
    let ended = false;
    return () => {
      if (ended) return;
      ended = true;
      this.serverReads--;
    };
  }

  private releaseSubscription(handle: number): void {
    this.subscriptionEnds.delete(handle);
    const release = this.activeSubscriptionReleases.get(handle);
    // Subscription ids are opaque facade results. Once their owner is gone,
    // duplicate public calls are intentionally no-ops rather than raw native
    // unsubscriptions (which could double-release a terminal handle).
    release?.();
  }

  private resolveSessionFromContext(): Session | null {
    return resolveClientSessionStateSync({
      appId: this.context.appId,
      accountId: this.context.accountId,
      jwtToken: this.context.jwtToken,
      cookieSession: this.context.cookieSession,
      trustedReservedSession: getTrustedReservedSession(this.context),
    }).internalSession;
  }

  private buildTransportAuthPayload(): {
    jwt_token: string | null;
    admin_secret?: string;
    backend_secret?: string;
    backend_session?: Session;
  } {
    const payload: {
      jwt_token: string | null;
      admin_secret?: string;
      backend_secret?: string;
      backend_session?: Session;
    } = { jwt_token: this.context.backendSecret ? null : (this.context.jwtToken ?? null) };
    // The namespace a device account was founded under, stated beside its
    // token for the app's backend to vouch for (see `localFirstFounding`).
    if (payload.jwt_token !== null && this.context.localFirstFounding) {
      (payload as { local_first_founding?: string }).local_first_founding =
        this.context.localFirstFounding;
    }
    // A backend open is a separate trusted-serving credential. Do not send an
    // incidental admin secret alongside it: server admission gives admin
    // precedence, which would turn this runtime's SYSTEM backend authority
    // into its adapter fallback wire identity.
    if (this.context.adminSecret && !this.context.backendSecret) {
      payload.admin_secret = this.context.adminSecret;
    }
    if (this.context.backendSecret) {
      payload.backend_secret = this.context.backendSecret;
      if (this.context.cookieSession) {
        payload.backend_session = this.context.cookieSession;
      }
    }
    return payload;
  }

  private constructor(
    runtime: Runtime,
    context: AppContext,
    runtimeOptions?: ConnectRuntimeOptions,
  ) {
    this.runtime = runtime;
    this.scheduler = getScheduler();
    this.context = context;
    this.resolvedSession = this.resolveSessionFromContext();
    this.runtime.useSession?.(this.resolvedSession);

    const onAuthFailure = runtimeOptions?.onAuthFailure;
    this.runtime.onAuthFailure((rawReason: string, message?: string) => {
      // A refused sign-in mechanism reaches a native link as "disabled",
      // named only in the server's message.
      const reason = authFailureReasonOf(rawReason, message);
      this.handleCredentialRefusal(reason);
      if (message === undefined) onAuthFailure?.(reason);
      else onAuthFailure?.(reason, message);
    });
    const onAuthRestored = runtimeOptions?.onAuthRestored;
    if (onAuthRestored) this.runtime.onAuthRestored?.(onAuthRestored);

    this.runtime.onMutationError((event) => {
      if (!event.handled) console.error("Unhandled Jazz mutation error", event);
    });
  }

  /**
   * Create client from a pre-constructed runtime.
   *
   * RuntimeSource implementations use this after selecting the platform runtime.
   *
   * @param runtime A runtime implementing the Runtime interface
   * @param context Application context
   * @returns Connected JazzClient instance
   */
  static connectWithRuntime(
    runtime: Runtime,
    context: AppContext,
    runtimeOptions?: ConnectRuntimeOptions,
  ): JazzClient {
    return new JazzClient(runtime, context, runtimeOptions);
  }

  /** @internal See {@link Runtime.serveThinTransaction}. */
  serveThinTransaction(request: Uint8Array): Promise<Uint8Array> {
    if (!this.runtime.serveThinTransaction)
      return Promise.reject(new Error("this runtime serves no thin transactions"));
    return this.runtime.serveThinTransaction(request);
  }

  /** @internal See {@link Runtime.releaseThinTransactions}. */
  async releaseThinTransactions(): Promise<void> {
    await this.runtime.releaseThinTransactions?.();
  }

  captureSnapshot(): Promise<SnapshotRef> {
    if (!this.runtime.captureSnapshot) return Promise.reject(new UnsupportedSnapshotError());
    return this.runtime.captureSnapshot();
  }

  beginTransaction(
    kind: TransactionKind,
    session?: Session,
    attribution?: string,
    reservedId?: OpenTransactionId,
  ): OpenTransactionId {
    return this.openTransaction(kind, session, attribution, reservedId);
  }

  /** @internal Explicit prerequisite opening; named so unused clients can be tree-shaken. */
  openTransaction(
    kind: TransactionKind,
    session: Session | undefined,
    attribution: string | undefined,
    reservedId: OpenTransactionId | undefined,
    prerequisite?: TransactionAdmission,
  ): OpenTransactionId {
    const id = reservedId ?? createOpenTransactionId();
    if (prerequisite) {
      const context = this.writeContext(session, attribution);
      const state: {
        pending?: Promise<void>;
        committing: boolean;
        unopened?: boolean;
        session?: Session;
        attribution?: string;
      } = {
        committing: false,
        unopened: true,
        session,
        attribution,
      };
      this.transactionPreparations.set(id, state);
      this.serverDemanded();
      state.pending = Promise.resolve().then(async () => {
        const assertCurrent = () => {
          if (this.discarded) throw new Error("Client discarded before transaction admission");
          if (this.shutdownPromise)
            throw new Error("Client shut down before transaction admission");
          if (this.transactionPreparations.get(id) !== state)
            throw new Error("Transaction was rolled back before admission");
        };
        assertCurrent();
        await prerequisite();
        assertCurrent();
        this.runtime.beginTransaction(kind, id, context);
        state.unopened = false;
      });
      state.pending.catch(() => {});
      return id;
    }
    const opened = this.runtime.beginTransaction(kind, id, this.writeContext(session, attribution));
    this.transactionPreparations.set(opened, { committing: false, session, attribution });
    this.serverDemanded();
    return opened;
  }

  /** @internal See {@link Runtime.retryAfterKey}. */
  retryAfterKey<T>(operation: () => T): T | Promise<T> {
    return this.runtime.retryAfterKey ? this.runtime.retryAfterKey(operation) : operation();
  }

  /** @internal Shared across schema clients attached to one runtime owner. */
  preparationOwner(): object {
    return this.runtime.preparationOwner ?? this.runtime;
  }

  onMutationError(
    listener: (event: MutationErrorEvent) => void,
    options?: MutationErrorListenerOptions,
  ): void {
    this.runtime.onMutationError(listener, options);
  }

  /**
   * @internal Observe every write this client commits, with the explicit
   * session and attribution it was made with. A backend context shares one
   * client between many `Db`s and uses this to route each rejection back to
   * the `Db` that made the write.
   */
  observeCommittedWrites(observer: CommittedWriteObserver): void {
    this.committedWriteObserver = observer;
  }

  private reportCommittedWrite<T extends TxId | Promise<TxId>>(
    txId: T,
    writer?: { session?: Session; attribution?: string },
  ): T {
    if (this.refusedWrites) {
      if (typeof txId === "string") this.lateWrites.add(txId);
      else
        txId.then(
          (committed) => this.lateWrites.add(committed),
          () => undefined,
        );
    } else {
      // A committed write is on its way to the server.
      this.serverDemanded();
      this.turn?.request(true);
    }
    const observer = this.committedWriteObserver;
    if (!observer) return txId;
    const session = writer?.session;
    const attribution = writer?.attribution;
    if (typeof txId === "string") observer(txId, session, attribution);
    else
      txId.then(
        (committed) => observer(committed, session, attribution),
        () => undefined,
      );
    return txId;
  }

  /**
   * @internal Register deferred physical preparation before returning a mutation.
   * Callbacks must use the underlying runtime, not re-enter this client's
   * transaction reads or commit (which wait for the registered preparation).
   */
  prepareTransaction(
    id: OpenTransactionId,
    prepare: (io: TransactionPreparationIO) => Promise<void>,
  ): Promise<void> {
    const state = this.transactionPreparations.get(id);
    if (!state || state.committing) {
      throw new Error("Cannot prepare a transaction that is closed or committing");
    }
    state.pending = (state.pending ?? Promise.resolve()).then(async () => {
      if (this.transactionPreparations.get(id) !== state) {
        throw new Error("Transaction was rolled back before preparation");
      }
      let active = true;
      const assertActive = () => {
        if (!active || this.transactionPreparations.get(id) !== state)
          throw new Error("Transaction preparation is no longer active");
      };
      try {
        await prepare({
          queryInternal: (query, options, session) => {
            assertActive();
            return this.queryWithoutPreparation(
              query,
              { ...options, openTransactionId: id },
              session,
            );
          },
          insertInternal: (table, values, options, session, attribution) => {
            assertActive();
            const writeContext = this.writeContext(session, attribution, id, options);
            const row = this.runtime.insert(table, values, writeContext, options?.id);
            return { ...row, values: row.values as Value[] };
          },
          updateInternal: (
            table,
            objectId,
            updates,
            updatedAt,
            session,
            attribution,
            _transaction,
            branch,
          ) => {
            assertActive();
            const writeContext = this.writeContext(session, attribution, id, { updatedAt, branch });
            return this.runtime.update(table, objectId, updates, writeContext);
          },
          upsertInternal: (table, objectId, values, options, session, attribution) => {
            assertActive();
            const writeContext = this.writeContext(session, attribution, id, options);
            return this.runtime.upsert(table, objectId, values, writeContext);
          },
          restoreInternal: (table, objectId, values, options, session, attribution) => {
            assertActive();
            const writeContext = this.writeContext(session, attribution, id, options);
            const row = this.runtime.restore(table, objectId, values, writeContext);
            return { ...row, values: row.values as Value[] };
          },
        });
      } finally {
        active = false;
      }
    });
    // Registration owns failures even if the caller never commits or waits.
    state.pending.catch(() => {});
    return state.pending;
  }

  private stageMutation(
    id: OpenTransactionId | undefined,
    values: InsertValues,
    write: (values: InsertValues) => MutationResult,
  ): MutationResult {
    if (!id || !this.transactionPreparations.get(id)?.pending) return write(values);
    const snapshot = structuredClone(values);
    this.prepareTransaction(id, async () => {
      write(snapshot);
    });
    return { kind: "staged", openTransactionId: id };
  }

  private stageRowMutation(
    id: OpenTransactionId | undefined,
    table: string,
    values: InsertValues,
    objectId: string | undefined,
    write: (values: InsertValues, objectId?: string) => InsertResult,
  ): InsertResult {
    if (!id || !this.transactionPreparations.get(id)?.pending) return write(values, objectId);
    const snapshot = structuredClone(values);
    // The returned logical row must not share mutable bytes with the queued write.
    const row = this.previewInsertInternal(table, snapshot, objectId);
    this.prepareTransaction(id, async () => {
      write(snapshot, row.id);
    });
    return { ...row, kind: "staged", openTransactionId: id };
  }

  /** @internal Prepare a return value without publishing or staging a physical row. */
  previewInsertInternal(table: string, values: InsertValues, objectId?: string): Row {
    if (!this.runtime.previewInsert) throw new Error("This runtime cannot prepare an inserted row");
    return this.runtime.previewInsert(table, cloneRowData(values), objectId);
  }

  commitTransaction(id: OpenTransactionId): WriteHandle {
    if (this.writesRefused) throw this.writesRefused;
    const state = this.transactionPreparations.get(id);
    if (state?.committing) throw new Error("Transaction is already committing");
    const runtime = this.runtime;
    const submitted = state?.pending
      ? state.pending.then(() => runtime.commitTransaction(id))
      : runtime.commitTransaction(id);
    if (typeof submitted === "string") {
      this.transactionPreparations.delete(id);
      return new WriteHandle(this.reportCommittedWrite(submitted, state), this);
    }
    if (state) state.committing = true;
    const txId = Promise.resolve(submitted).then(
      (committed) => {
        this.transactionPreparations.delete(id);
        return committed;
      },
      (error) => {
        if (state) state.committing = false;
        throw error;
      },
    );
    return new WriteHandle(this.reportCommittedWrite(txId, state), this);
  }

  /** @internal See {@link Runtime.hasStagedTransactionWrites}. */
  hasStagedTransactionWrites(id: OpenTransactionId): boolean | undefined {
    if (this.transactionPreparations.get(id)?.unopened) return false;
    return this.runtime.hasStagedTransactionWrites?.(id);
  }

  /** @internal See {@link Runtime.transactionRefusal}. */
  transactionRefusal(id: OpenTransactionId): Error | undefined {
    return this.runtime.transactionRefusal?.(id);
  }

  rollbackTransaction(id: OpenTransactionId): Promise<boolean> {
    const unopened = this.transactionPreparations.get(id)?.unopened;
    this.transactionPreparations.delete(id);
    if (unopened) return Promise.resolve(true);
    return this.runtime.rollbackTransaction(id);
  }

  /**
   * Enable backend-scoped sync auth for this client.
   *
   * In backend mode, sync/event transport uses `X-Jazz-Backend-Secret` instead
   * of end-user auth headers and intentionally does not send admin headers.
   */
  asBackend(): JazzClient {
    if (!this.context.backendSecret) {
      throw new Error("backendSecret required for backend mode");
    }
    if (!this.context.serverUrl) {
      throw new Error("serverUrl required for backend mode");
    }
    return this;
  }

  /**
   * @internal The server refused this client's credential. A refusal the app
   * renews holds Global waits until the new credential reconnects, as an
   * outage does; with nothing to renew it, the runtime ends them and its
   * remote subscriptions as a terminal failure (#3923).
   */
  handleCredentialRefusal(reason: AuthFailureReason): void {
    // A device account refused for want of its post-quantum key renews too:
    // it publishes the key again and signs in with it.
    const renewable = isRenewableAuthFailure(reason) || reason === "update_required";
    if (renewable && credentialRenewal.get(this)?.(reason) === true) return;
    this.runtime.endCredentialWait?.();
  }

  private updateAuthSnapshot(update: AuthUpdate, updateRuntime = true): void {
    const previousJwtToken = this.context.jwtToken;
    const previousCookieSession = this.context.cookieSession;
    const previousTrustedReservedSession = getTrustedReservedSession(this.context);
    const previousResolvedSession = this.resolvedSession;

    if (update.mode === "bearer") {
      this.context.jwtToken = update.jwtToken;
      this.context.cookieSession = undefined;
      setTrustedReservedSession(this.context, update.trustedReservedSession);
    } else {
      this.context.jwtToken = undefined;
      this.context.cookieSession = update.cookieSession;
      setTrustedReservedSession(this.context, undefined);
    }

    try {
      this.resolvedSession = this.resolveSessionFromContext();
      this.runtime.useSession?.(this.resolvedSession);
      if (updateRuntime) {
        this.runtime.updateAuth(JSON.stringify(this.buildTransportAuthPayload()));
      }
    } catch (error) {
      this.context.jwtToken = previousJwtToken;
      this.context.cookieSession = previousCookieSession;
      setTrustedReservedSession(this.context, previousTrustedReservedSession);
      this.resolvedSession = previousResolvedSession;
      this.runtime.useSession?.(previousResolvedSession);
      throw error;
    }
  }

  updateAuthToken(jwtToken?: string): void {
    this.updateAuthSnapshot({ mode: "bearer", jwtToken });
  }

  /** @internal Accept an auth update already applied by the owning connection. */
  acceptAuthUpdate(update: AuthUpdate): void {
    this.updateAuthSnapshot(update, false);
  }

  /** @internal Update a token minted by a dedicated first-party reserved auth flow. */
  updateTrustedAuthToken(jwtToken: string, session: Session): void {
    this.updateAuthSnapshot({
      mode: "bearer",
      jwtToken,
      trustedReservedSession: session,
    });
  }

  updateCookieSession(cookieSession?: Session): void {
    this.updateAuthSnapshot({ mode: "cookie", cookieSession });
  }

  private normalizeQueryExecutionOptions(
    options?: InternalQueryExecutionOptions,
  ): ResolvedInternalQueryExecutionOptions {
    const resolved = resolveEffectiveQueryExecutionOptions(this.context, options);
    if (!options?.openTransactionId) {
      return resolved;
    }
    return {
      ...resolved,
      openTransactionId: options.openTransactionId,
    };
  }

  /**
   * @internal `db.waitForSync` for the writes `session` makes through this
   * client (none: its own), on the runtime's native path.
   */
  async waitForSyncAs(session: Session | undefined, signal?: AbortSignal): Promise<void> {
    if (!this.runtime.waitForPendingWrites)
      throw new Error("Runtime does not support waiting for sync");
    await this.runtime.waitForPendingWrites("global", {
      throughOutage: true,
      signal,
      sync: { writeContext: this.writeContext(session) ?? null },
    });
  }

  /**
   * Resolve the writing session and encode the runtime write context. An
   * insert/restore branch selector is lowered to a head-only branch view.
   */
  private writeContext(
    explicitSession?: Session,
    attribution?: string,
    openTransactionId?: OpenTransactionId,
    {
      updatedAt,
      branch: selected,
      addCreatorAsMember,
    }: {
      updatedAt?: number;
      branch?: BranchView | BranchSelector;
      addCreatorAsMember?: boolean;
    } = {},
  ): string | undefined {
    // An explicit attribution without a session writes as no session, not the client's.
    const session =
      explicitSession ||
      (attribution === undefined ? (this.resolvedSession ?? undefined) : undefined);
    const branch = selected && ("head" in selected ? selected : { head: selected });
    if (
      !session &&
      attribution === undefined &&
      !openTransactionId &&
      updatedAt === undefined &&
      addCreatorAsMember === undefined &&
      !branch
    ) {
      return undefined;
    }
    if (
      attribution === undefined &&
      session &&
      !openTransactionId &&
      updatedAt === undefined &&
      addCreatorAsMember === undefined &&
      !branch
    ) {
      return JSON.stringify(serializeRuntimeSession(session));
    }

    const payload: WriteContextPayload = {};
    if (session) {
      payload.session = serializeRuntimeSession(session);
    }
    if (attribution !== undefined) {
      payload.attribution = attribution;
    }
    if (updatedAt !== undefined) {
      payload.updated_at = normalizeUpdatedAt(updatedAt);
    }
    if (addCreatorAsMember !== undefined) {
      payload.addCreatorAsMember = addCreatorAsMember;
    }
    if (openTransactionId) {
      payload.transaction_id = openTransactionId;
    }
    if (branch) {
      payload.branch_view = {
        head: encodeBranchSelector(branch.head),
        base: encodeBranchViewBase(branch.base),
      };
    }
    return JSON.stringify(payload);
  }

  /**
   * Insert a new row into a table without waiting for durability.
   */
  insert(
    table: string,
    values: InsertValues,
    options?: InsertOptions,
    session?: Session,
    attribution?: string,
  ): WriteResult<Row> {
    const row = this.insertInternal(table, values, options, session, attribution);
    return new WriteResult(
      row,
      this.reportCommittedWrite(committedTxId(row), { session, attribution }),
      this,
    );
  }

  /**
   * Consume one host byte/text stream and atomically insert the resulting
   * scalar with the other row values. The streamed value is intentionally not
   * copied back into the returned handle.
   */
  async insertStreaming(
    table: string,
    values: InsertValues,
    column: string,
    source: StreamingValueSource,
    options?: InsertOptions,
    session?: Session,
    attribution?: string,
  ): Promise<WriteHandle<{ id: string }>> {
    return this.streamingMutation(
      "insert",
      table,
      values,
      column,
      source,
      options,
      session,
      attribution,
    );
  }

  async updateStreaming(
    table: string,
    objectId: string,
    values: InsertValues,
    column: string,
    source: StreamingValueSource,
    options?: UpdateOptions,
    session?: Session,
    attribution?: string,
  ): Promise<WriteHandle<{ id: string }>> {
    return this.streamingMutation(
      "update",
      table,
      values,
      column,
      source,
      options,
      session,
      attribution,
      objectId,
    );
  }

  async upsertStreaming(
    table: string,
    objectId: string,
    values: InsertValues,
    column: string,
    source: StreamingValueSource,
    options?: UpdateOptions,
    session?: Session,
    attribution?: string,
  ): Promise<WriteHandle<{ id: string }>> {
    return this.streamingMutation(
      "upsert",
      table,
      values,
      column,
      source,
      options,
      session,
      attribution,
      objectId,
    );
  }

  private async streamingMutation(
    mutation: StreamingMutationKind,
    table: string,
    values: InsertValues,
    column: string,
    source: StreamingValueSource,
    options?: InsertOptions | UpdateOptions,
    session?: Session,
    attribution?: string,
    objectId?: string,
  ): Promise<WriteHandle<{ id: string }>> {
    const result = await this.runStreamingMutation(
      mutation,
      table,
      values,
      column,
      source,
      options,
      session,
      attribution,
      objectId,
    );
    if (result.kind !== "committed") {
      throw new Error("Streaming mutations cannot be staged inside an open transaction");
    }
    return new WriteHandle(this.reportCommittedWrite(result.txId, { session, attribution }), this, {
      id: result.id,
    });
  }

  /**
   * @internal Stage a streamed mutation in open transaction
   * `openTransactionId`; it commits with the transaction.
   */
  async streamingMutationInTransaction(
    mutation: StreamingMutationKind,
    table: string,
    values: InsertValues,
    column: string,
    source: StreamingValueSource,
    openTransactionId: OpenTransactionId,
    options?: InsertOptions | UpdateOptions,
    session?: Session,
    attribution?: string,
    objectId?: string,
  ): Promise<{ id: string }> {
    const result = await this.runStreamingMutation(
      mutation,
      table,
      values,
      column,
      source,
      options,
      session,
      attribution,
      objectId,
      openTransactionId,
    );
    if (result.kind !== "staged") {
      throw new Error("A streaming mutation in a transaction must be staged in it");
    }
    return { id: result.id };
  }

  private async runStreamingMutation(
    mutation: StreamingMutationKind,
    table: string,
    values: InsertValues,
    column: string,
    source: StreamingValueSource,
    options?: InsertOptions | UpdateOptions,
    session?: Session,
    attribution?: string,
    objectId?: string,
    openTransactionId?: OpenTransactionId,
  ): Promise<StreamingInsertResult> {
    if (!this.runtime.streamingMutation) {
      throw new Error("This runtime does not support streaming mutations");
    }
    const writeContext = this.writeContext(session, attribution, openTransactionId, options);
    return this.runtime.streamingMutation(
      mutation,
      table,
      values,
      column,
      source,
      writeContext,
      objectId ?? ("id" in (options ?? {}) ? (options as InsertOptions).id : undefined),
    );
  }

  /**
   * @internal
   */
  insertInternal(
    table: string,
    values: InsertValues,
    options?: InsertOptions,
    session?: Session,
    attribution?: string,
    openTransactionId?: OpenTransactionId,
  ): InsertResult {
    const writeContext = this.writeContext(session, attribution, openTransactionId, options);
    const row = this.stageRowMutation(
      openTransactionId,
      table,
      values,
      options?.id,
      (prepared, objectId) => this.runtime.insert(table, prepared, writeContext, objectId),
    );
    return {
      ...row,
      values: row.values as Value[],
    };
  }

  /**
   * Restore a soft-deleted row with a caller-supplied id without waiting for durability.
   */
  restore(
    table: string,
    objectId: string,
    values: InsertValues,
    options?: RestoreOptions,
    session?: Session,
    attribution?: string,
  ): WriteResult<Row> {
    const row = this.restoreInternal(table, objectId, values, options, session, attribution);
    return new WriteResult(
      row,
      this.reportCommittedWrite(committedTxId(row), { session, attribution }),
      this,
    );
  }

  /**
   * @internal
   */
  restoreInternal(
    table: string,
    objectId: string,
    values: InsertValues,
    options?: RestoreOptions,
    session?: Session,
    attribution?: string,
    openTransactionId?: OpenTransactionId,
  ): InsertResult {
    const writeContext = this.writeContext(session, attribution, openTransactionId, options);
    const row = this.stageRowMutation(openTransactionId, table, values, objectId, (prepared) =>
      this.runtime.restore(table, objectId, prepared, writeContext),
    );
    return {
      ...row,
      values: row.values as Value[],
    };
  }

  /**
   * Create or update a row with a caller-supplied id without waiting for durability.
   */
  upsert(
    table: string,
    objectId: string,
    values: InsertValues,
    options?: UpdateOptions,
    session?: Session,
    attribution?: string,
  ): WriteHandle {
    const result = this.upsertInternal(table, objectId, values, options, session, attribution);
    return new WriteHandle(
      this.reportCommittedWrite(committedTxId(result), { session, attribution }),
      this,
    );
  }

  /**
   * @internal
   */
  upsertInternal(
    table: string,
    objectId: string,
    values: InsertValues,
    options?: UpdateOptions,
    session?: Session,
    attribution?: string,
    openTransactionId?: OpenTransactionId,
  ): MutationResult {
    const writeContext = this.writeContext(session, attribution, openTransactionId, options);
    return this.stageMutation(openTransactionId, values, (prepared) =>
      this.runtime.upsert(table, objectId, prepared, writeContext),
    );
  }

  /**
   * Execute a query and return all matching rows.
   *
   * @param query JSON-encoded runtime query specification
   * @param options Optional read durability options
   * @returns Array of matching rows
   */
  async query(query: string, options?: QueryExecutionOptions, session?: Session): Promise<Row[]> {
    return this.queryInternal(query, publicQueryExecutionOptions(options), session);
  }

  /** @internal */
  async queryInternal(
    query: string,
    options?: InternalQueryExecutionOptions,
    session?: Session,
  ): Promise<Row[]> {
    const preparation = options?.openTransactionId
      ? this.transactionPreparations.get(options.openTransactionId)?.pending
      : undefined;
    if (preparation) await preparation;
    return this.queryWithoutPreparation(query, options, session);
  }

  private async queryWithoutPreparation(
    query: string,
    options?: InternalQueryExecutionOptions,
    session?: Session,
  ): Promise<Row[]> {
    const normalizedOptions = this.normalizeQueryExecutionOptions(options);
    const effectiveSession = session ?? this.resolvedSession;
    const sessionJson = effectiveSession
      ? JSON.stringify(serializeRuntimeSession(effectiveSession))
      : undefined;
    let optionsJson = encodeQueryExecutionOptions(normalizedOptions);
    this.reads++;
    try {
      const earlier = options?.after === undefined ? this.earlierWrites(options) : options.after;
      const turn = this.turnFor(normalizedOptions);
      if (turn) await turn;
      this.admittedReads++;
      try {
        if (earlier)
          optionsJson = encodeQueryExecutionOptions(
            await this.afterWrites(earlier, normalizedOptions),
          );
        const results = await this.runtime.query(
          query,
          sessionJson,
          normalizedOptions.tier,
          optionsJson,
        );
        return results as Row[];
      } finally {
        this.admittedReads--;
      }
    } finally {
      this.reads--;
    }
  }

  /**
   * Update a row by ID without waiting for durability.
   */
  update(
    table: string,
    objectId: string,
    updates: Record<string, Value>,
    options?: UpdateOptions,
    session?: Session,
    attribution?: string,
  ): WriteHandle {
    const result = this.updateInternal(
      table,
      objectId,
      updates,
      options?.updatedAt,
      session,
      attribution,
      undefined,
      options?.branch,
    );
    return new WriteHandle(
      this.reportCommittedWrite(committedTxId(result), { session, attribution }),
      this,
    );
  }

  /** @internal Typed `Db.update` diff lowering; not exposed as an imperative API. */
  updateLargeValues(
    table: string,
    objectId: string,
    updates: Record<string, Value>,
    descriptors: readonly unknown[],
    options?: UpdateOptions,
    session?: Session,
    attribution?: string,
  ): WriteHandle {
    const result = this.updateLargeValuesInternal(
      table,
      objectId,
      updates,
      descriptors,
      options?.updatedAt,
      session,
      attribution,
      undefined,
      options?.branch,
    );
    return new WriteHandle(
      this.reportCommittedWrite(committedTxId(result), { session, attribution }),
      this,
    );
  }

  /** @internal */
  updateLargeValuesInternal(
    table: string,
    objectId: string,
    updates: Record<string, Value>,
    descriptors: readonly unknown[],
    updatedAt?: number,
    session?: Session,
    attribution?: string,
    openTransactionId?: OpenTransactionId,
    branch?: BranchView,
  ): MutationResult {
    // Through a branch view the runtime edits the value the view shows; a
    // runtime that cannot (the thin runtime) refuses explicitly.
    const writeContext = this.writeContext(session, attribution, openTransactionId, {
      updatedAt,
      branch,
    });
    if (!this.runtime.updateLargeValues) {
      throw new Error("Native runtime does not support typed partial-value updates.");
    }
    return this.runtime.updateLargeValues(table, objectId, updates, descriptors, writeContext);
  }

  /**
   * @internal
   */
  updateInternal(
    table: string,
    objectId: string,
    updates: Record<string, Value>,
    updatedAt?: number,
    session?: Session,
    attribution?: string,
    openTransactionId?: OpenTransactionId,
    branch?: BranchView,
  ): MutationResult {
    const writeContext = this.writeContext(session, attribution, openTransactionId, {
      updatedAt,
      branch,
    });
    return this.stageMutation(openTransactionId, updates, (prepared) =>
      this.runtime.update(table, objectId, prepared, writeContext),
    );
  }

  /**
   * Delete a row by ID without waiting for durability.
   */
  delete(
    table: string,
    objectId: string,
    options?: DeleteOptions,
    session?: Session,
    attribution?: string,
  ): WriteHandle {
    const result = this.deleteInternal(
      table,
      objectId,
      options?.updatedAt,
      session,
      attribution,
      undefined,
      options?.branch,
    );
    return new WriteHandle(
      this.reportCommittedWrite(committedTxId(result), { session, attribution }),
      this,
    );
  }

  canInsertLocally(table: string, values: InsertValues, session?: Session): PermissionAdvice {
    if (!this.runtime.canInsertLocally) {
      throw new Error("Runtime does not support write-policy dry-run insert checks.");
    }
    return this.runtime.canInsertLocally(
      table,
      values,
      session ?? this.resolvedSession ?? undefined,
    );
  }

  canReadLocally(table: string, objectId: string, session?: Session): PermissionAdvice {
    if (!this.runtime.canReadLocally) {
      throw new Error("Runtime does not support read-policy dry-run checks.");
    }
    return this.runtime.canReadLocally(
      table,
      objectId,
      session ?? this.resolvedSession ?? undefined,
    );
  }

  canUpdateLocally(
    table: string,
    objectId: string,
    values: Record<string, Value>,
    session?: Session,
  ): PermissionAdvice {
    if (!this.runtime.canUpdateLocally) {
      throw new Error("Runtime does not support write-policy dry-run update checks.");
    }
    return this.runtime.canUpdateLocally(
      table,
      objectId,
      values,
      session ?? this.resolvedSession ?? undefined,
    );
  }

  canDeleteLocally(table: string, objectId: string, session?: Session): PermissionAdvice {
    if (!this.runtime.canDeleteLocally) {
      throw new Error("Runtime does not support write-policy dry-run delete checks.");
    }
    return this.runtime.canDeleteLocally(
      table,
      objectId,
      session ?? this.resolvedSession ?? undefined,
    );
  }

  requestInsertPermissionAdvice(
    table: string,
    values: InsertValues,
    session?: Session,
  ): Promise<PermissionAdvice> {
    return this.inTurn(
      () =>
        this.runtime.requestInsertPermissionAdvice?.(
          table,
          values,
          session ?? this.resolvedSession ?? undefined,
        ) ?? Promise.resolve("unknown"),
    );
  }

  /** For the Inspector's `explain`; see {@link Runtime.explainReadClauses}. */
  explainReadClauses(table: string, rows: string[], session: Session): ExplainedRows {
    if (!this.runtime.explainReadClauses) {
      throw new Error("explain is not supported yet by this runtime");
    }
    return this.runtime.explainReadClauses(table, rows, session);
  }

  requestReadPermissionAdvice(
    table: string,
    objectId: string,
    session?: Session,
  ): Promise<PermissionAdvice> {
    return this.inTurn(
      () =>
        this.runtime.requestReadPermissionAdvice?.(
          table,
          objectId,
          session ?? this.resolvedSession ?? undefined,
        ) ?? Promise.resolve("unknown"),
    );
  }

  requestUpdatePermissionAdvice(
    table: string,
    objectId: string,
    values: Record<string, Value>,
    session?: Session,
  ): Promise<PermissionAdvice> {
    return this.inTurn(
      () =>
        this.runtime.requestUpdatePermissionAdvice?.(
          table,
          objectId,
          values,
          session ?? this.resolvedSession ?? undefined,
        ) ?? Promise.resolve("unknown"),
    );
  }

  requestDeletePermissionAdvice(
    table: string,
    objectId: string,
    session?: Session,
  ): Promise<PermissionAdvice> {
    return this.inTurn(
      () =>
        this.runtime.requestDeletePermissionAdvice?.(
          table,
          objectId,
          session ?? this.resolvedSession ?? undefined,
        ) ?? Promise.resolve("unknown"),
    );
  }

  /**
   * @internal
   */
  deleteInternal(
    table: string,
    objectId: string,
    updatedAt?: number,
    session?: Session,
    attribution?: string,
    openTransactionId?: OpenTransactionId,
    branch?: BranchView,
  ): MutationResult {
    const writeContext = this.writeContext(session, attribution, openTransactionId, {
      updatedAt,
      branch,
    });
    return this.stageMutation(openTransactionId, {}, () =>
      this.runtime.delete(table, objectId, writeContext),
    );
  }

  /**
   * Subscribe to a query and receive updates when results change.
   *
   * @param callbacks Delta callback, or callbacks object with terminal error handling.
   * Legacy function-form subscriptions report terminal failures to `console.error`.
   * @param options Optional read durability options
   * @returns Subscription ID for unsubscribing
   */
  subscribe(
    query: string,
    callbacks: SubscriptionCallback | SubscriptionCallbacks,
    options?: QueryExecutionOptions,
    session?: Session,
  ): number {
    return this.subscribeInternal(query, callbacks, publicQueryExecutionOptions(options), session);
  }

  /** @internal */
  subscribeInternal(
    query: string,
    callbacks: SubscriptionCallback | SubscriptionCallbacks,
    options?: InternalQueryExecutionOptions,
    session?: Session,
  ): number {
    const { onUpdate, onError } =
      typeof callbacks === "function" ? { onUpdate: callbacks, onError: undefined } : callbacks;
    const normalizedOptions = this.normalizeQueryExecutionOptions(options);
    const effectiveSession = session ?? this.resolvedSession;
    const sessionJson = effectiveSession
      ? JSON.stringify(serializeRuntimeSession(effectiveSession))
      : undefined;
    const optionsJson = encodeQueryExecutionOptions(normalizedOptions);

    const earlier = this.earlierWrites(options) ?? undefined;
    const ended = this.turn || earlier ? new AbortController() : undefined;
    let begin!: () => void;
    const begun = new Promise<void>((resolve) => (begin = resolve));
    let turn: Promise<void> | undefined;
    const handle = this.runtime.createSubscription(
      query,
      sessionJson,
      normalizedOptions.tier,
      optionsJson,
      earlier &&
        begun
          .then(() => turn)
          .then(() => this.afterWrites(earlier, normalizedOptions, ended!.signal))
          .then(encodeQueryExecutionOptions),
    );

    let terminal = false;
    let nativeHandleReleased = false;
    const releaseNativeHandle = () => {
      if (nativeHandleReleased) return;
      nativeHandleReleased = true;
      ended?.abort();
      if (this.activeSubscriptionReleases.get(handle) === releaseSubscription) {
        this.activeSubscriptionReleases.delete(handle);
      }
      this.runtime.unsubscribe(handle);
    };
    const releaseSubscription = () => {
      // A public unsubscribe is terminal too: a queued native frame must not
      // re-enter application callbacks after its owner has been released.
      terminal = true;
      releaseNativeHandle();
    };
    this.registerSubscriptionRelease(handle, releaseSubscription);
    const terminate = (error: Error, unsubscribe: boolean) => {
      if (terminal) return;
      terminal = true;
      this.subscriptionEnds.delete(handle);
      if (unsubscribe) this.releaseSubscription(handle);
      if (!onError) {
        console.error("Unhandled Jazz subscription error", error);
        return;
      }
      try {
        onError(error);
      } catch (callbackError) {
        console.error("Jazz subscription error callback failed", callbackError);
      }
    };

    try {
      this.runtime.executeSubscription(handle, (result) => {
        if (terminal) return;
        if (result instanceof Error) {
          // A terminal callback means this facade owns the now-dead native
          // handle. Release it even if the core stream has stopped producing.
          terminate(result, true);
          return;
        }
        try {
          onUpdate(result);
        } catch (error) {
          // User callback failures must not escape through the native tick or
          // leave a live source publishing behind the terminal notification.
          terminate(toError(error), true);
        }
      });
    } catch (error) {
      // createSubscription already transferred ownership to this facade. If
      // callback installation fails synchronously, no caller can own the
      // handle because subscribe() has not returned it yet.
      this.releaseSubscription(handle);
      throw error;
    }
    if (ended && !terminal) {
      turn = this.turnFor(normalizedOptions, ended.signal);
      turn?.catch((error) => terminate(toError(error), true));
    }
    begin();
    if (!terminal) this.subscriptionEnds.set(handle, (error) => terminate(error, true));

    return handle;
  }

  /**
   * Unsubscribe from a query.
   *
   * @param subscriptionId ID returned from subscribe()
   */
  unsubscribe(subscriptionId: number): void {
    this.releaseSubscription(subscriptionId);
  }

  /**
   * Connect to a Jazz server over WebSocket using the Rust transport layer.
   *
   * Accepts an HTTP/HTTPS server URL (e.g. "http://localhost:4000") and
   * converts it to the corresponding WebSocket `/ws` endpoint URL before
   * passing it to the underlying Rust runtime's `connect()`.  Already-WS URLs
   * are passed through unchanged.
   *
   * @param url  Server URL — http(s):// or ws(s)://. `/apps/<appId>/ws` is appended automatically.
   * @param auth Authentication credentials for the connection.
   */
  connectTransport(url: string, auth: AuthConfig): void {
    this.runtime.connect(httpUrlToWs(url, this.context.appId), JSON.stringify(auth));
  }

  /**
   * Temporarily disconnect from the Jazz server without closing local runtime state.
   */
  async disconnectTransport(): Promise<void> {
    await this.runtime.disconnect({ rejectWaiters: false });
  }

  /**
   * Get the current schema.
   */
  getSchema(): WasmSchema {
    return normalizeRuntimeSchema(this.context.schema);
  }

  /** @internal Connection managers use this to attach native peer transports. */
  getRuntime(): Runtime {
    return this.runtime;
  }

  async waitForTransaction(
    txId: TxId | Promise<TxId>,
    tier: DurabilityTier,
    ready?: Promise<void>,
    timeoutMs?: number,
  ): Promise<void> {
    validateWriteWaitTimeout(timeoutMs);
    if (this.refusedWrites) {
      const committed = await txId;
      const refused = this.refusedWrites.get(committed);
      if (refused) throw refused;
      if (this.lateWrites.has(committed))
        throw new Error("The write didn't reach the server: its connection had closed");
      if (this.refusalsForgotten)
        throw new Error("Whether the server accepted this write is no longer known: wait sooner");
      await ready;
      return;
    }
    // A timeout ends the wait here and in the runtime, so an abandoned wait
    // leaves no runtime work behind.
    const control = new AbortController();
    const ended = new Promise<never>((_, reject) => {
      control.signal.addEventListener("abort", () => reject(control.signal.reason), {
        once: true,
      });
    });
    ended.catch(() => undefined);
    let timer: ReturnType<typeof setTimeout> | undefined;
    if (timeoutMs !== undefined) {
      timer = setTimeout(
        () => control.abort(new WriteWaitTimeoutError(tier, timeoutMs)),
        timeoutMs,
      );
    }
    try {
      // Register before awaiting host readiness. Readiness still gates completion,
      // including runtimes that do not themselves need to defer transport progress.
      const completion = this.runtime.waitForTransaction(txId, tier, {
        ...(ready ? { ready } : {}),
        signal: control.signal,
      });
      completion.catch(() => undefined);
      await Promise.race([Promise.all([ready, completion]), ended]);
    } catch (error) {
      if (control.signal.aborted && error === control.signal.reason) throw error;
      if (this.turn) this.reportedWrites.add(await txId);
      throw this.normalizeTransactionWaitError(error);
    } finally {
      clearTimeout(timer);
      if (!control.signal.aborted) control.abort(new Error("write wait ended"));
    }
  }

  /** @internal */
  async waitForSerializableTransaction(
    txId: TxId | Promise<TxId>,
    timeoutMs?: number,
  ): Promise<void> {
    const hasAuthority =
      Boolean(this.context.serverUrl) || this.runtime.nativeUpstreamConfigured?.() === true;
    // Hand the unresolved ID to the runtime wait so `timeoutMs` also covers a
    // commit that has not returned it yet. A commit that fails surfaces its own
    // error unchanged, not one normalized as a runtime wait failure.
    let commitFailure: { error: unknown } | undefined;
    const committed = Promise.resolve(txId).catch((error: unknown) => {
      commitFailure = { error };
      throw error;
    });
    committed.catch(() => undefined);
    try {
      await this.waitForTransaction(
        committed,
        hasAuthority ? "global" : "local",
        undefined,
        timeoutMs,
      );
    } catch (error) {
      if (commitFailure) throw commitFailure.error;
      throw error;
    }
  }

  private normalizeTransactionWaitError(error: unknown): Error {
    return rejectionFromRuntimeWaitError(error) ?? toError(error);
  }

  /**
   * Shutdown the client and release resources.
   */
  async shutdown(): Promise<void> {
    if (this.shutdownPromise) {
      return await this.shutdownPromise;
    }

    this.shutdownPromise = (async () => {
      // Close runtime if it supports explicit shutdown.
      if (this.runtime.close) {
        await this.runtime.close();
      } else {
        this.runtime.disconnect({ rejectWaiters: false });
      }
    })();

    return await this.shutdownPromise;
  }

  /** @internal Abandon runtime work after external storage invalidation/reset. */
  discard(): void {
    this.discarded = true;
    this.runtime.discard?.();
  }

  /**
   * @internal Refuse every later commit with `error`: this tab yielded its
   * store to a newer build of the app and reloads, which would lose them.
   * A transaction opened before commits through here, not through the Db.
   */
  refuseWrites(error: Error): void {
    this.writesRefused = error;
  }

  /** Whether this client's runtime can delete its local store. */
  supportsClientStorageReset(): boolean {
    return this.runtime.canClearClientStorage?.() === true;
  }

  async clearClientStorage(): Promise<{ pendingUploads?: number } | void> {
    if (!this.runtime.clearClientStorage) {
      throw new Error("Runtime does not support client storage reset.");
    }

    return await this.runtime.clearClientStorage();
  }
}
