/**
 * A runtime with no local engine (SPEC 8.14). The server evaluates every
 * query under this connection's session and sends finished results; writes
 * run on the server as that session. It backs the ordinary `Db` facade, so
 * the query and write API are the same as a local-first client's.
 *
 * Transactions, branch and snapshot views, and large-value updates and
 * streams run on the server too: their options travel as the native
 * bindings take them, and the server binds every write and read to the
 * session. Not supported: writes while offline beyond the reconnect that
 * follows, and backend attribution.
 */
import type {
  InsertValues,
  RuntimeSubscriptionDelta,
  Value,
  WasmSchema,
} from "../drivers/types.js";
import type {
  InsertResult,
  MutationErrorEvent,
  MutationErrorListenerOptions,
  MutationResult,
  OpenTransactionId,
  Runtime,
  RuntimeWriteWaitOptions,
  StreamingInsertResult,
  StreamingMutationKind,
  StreamingValueSource,
  TransactionKind,
  TxId,
} from "../runtime/client.js";
import { parseSnapshotRef, type SnapshotRef } from "../runtime/snapshot-ref.js";
import {
  CONNECTED,
  CONNECTING,
  linkFailureOf,
  offlineLink,
  stoppedLink,
  type LinkFailure,
  type LinkStatus,
  type OfflineReason,
  type UploadStatus,
} from "../runtime/sync-status.js";
import { streamingChunks } from "../runtime/streaming-source.js";
import { runtimeRandomBytes } from "../runtime/runtime-entropy.js";
import { writeRow } from "../runtime/write-row.js";
import { bytesToHex, formatUuid } from "../runtime/hex.js";
import { RuntimeClosedError } from "../runtime/runtime-closed-error.js";
import { canonicalAuthorSubject } from "../runtime/author-id.js";
import { withAnsweredAt } from "../runtime/as-of.js";
import type { Session } from "../runtime/context.js";
import {
  PostcardReader,
  readNativeSubscriptionDelta,
} from "../runtime/native-runtime/native-codec.js";
import {
  addNestedOuterColumns,
  assertNoUnsupportedPermissionIntrospection,
  assertSupportedReadOptions,
  branchViewFromWriteContext,
  decodeSubscriptionDelta,
  effectiveUpdatedAtMs,
  openTransactionIdFromOptions,
  parseUuid,
  queryHasArraySubqueries,
  queryIncludesDeleted,
  readOptions,
  readRelationSnapshot,
  readRowBatches,
  rowsFromBatches,
  rowsFromRelationSnapshot,
  subscriptionOutputColumns,
  txIdFromContext,
  type EncodedBranchView,
  type SubscriptionOutputColumns,
} from "../runtime/native-runtime/native-runtime-adapter.js";
import { encodeSchema } from "../runtime/native-runtime/schema-codec.js";
import {
  WebSocketCarrier,
  peerIdentityForWebSocketAuth,
  classifyWireLinkFailure,
  FEATURE_TEXT_AFFIX_PREDICATES,
  isReauthenticateWireError,
  wireAuthFailureReason,
  type WebSocketConstructor,
  type WireError,
} from "../runtime/native-runtime/websocket.js";
import {
  FEATURE_NULL_DEFAULTS,
  FEATURE_THIN_RESULTS,
  FEATURE_THIN_VIEW_PARTIAL_UPDATES,
  decodeThinResponse,
  encodeAdmittedThinRequest,
  MAX_THIN_MESSAGE_BYTES,
  ThinAssembler,
  thinWireFrames,
  isThinResponse,
  type ThinBody,
  type ThinOp,
  type ThinRequest,
} from "./wire.js";
import {
  EncryptedGuard,
  type AdmittedStream,
  type BeginStreamDescription,
  type ThinRefusalReason,
  type ThinRequestDescription,
} from "./encrypted-guard.js";
import { EncryptionNeedsLocalFirstError } from "../runtime/encryption-needs-local-first.js";

/** @internal What a refusal of an operation on an encrypted column becomes. */
export type ThinRefusalReview = (
  refusal: EncryptionNeedsLocalFirstError,
  inTransaction: boolean,
) => EncryptionNeedsLocalFirstError;

export interface ThinRuntimeOptions {
  /** @internal A signed-in client's new spaces add their creator by default. */
  addCreatorAsMember?: boolean;
  /** WebSocket implementation; the global one by default. */
  WebSocket?: WebSocketConstructor;
  /** Delays between reconnect attempts, in ms; the last one repeats. */
  reconnectDelaysMs?: readonly number[];
  /** How long connecting may keep failing before the link reports an outage. */
  outageReportMs?: number;
  /**
   * The canonical author this client acts as, with its account. The server
   * admits a public session only for the account its credential is assigned to.
   */
  author?: string;
}

/** A request failed on the server. `code` is the engine's stable error code. */
export class ThinRemoteError extends Error {
  constructor(
    readonly code: string,
    message: string,
  ) {
    super(message);
    this.name = "ThinRemoteError";
  }
}

/**
 * The backend serving this session's transactions could not learn whether a
 * commit applied: the core didn't confirm it in time. It may have applied,
 * or may still: don't retry it as if it failed. Read the rows it wrote to
 * find out.
 */
export class ThinCommitOutcomeUnknownError extends ThinRemoteError {
  constructor(message: string) {
    super(COMMIT_OUTCOME_UNKNOWN, message);
    this.name = "ThinCommitOutcomeUnknownError";
  }
}

/** The code of a commit whose outcome is unknown (SPEC 8.14). */
export const COMMIT_OUTCOME_UNKNOWN = "commit_outcome_unknown";

/** The error a thin request's error answer is thrown as. */
export function thinRemoteError(code: string, message: string): ThinRemoteError {
  return code === COMMIT_OUTCOME_UNKNOWN
    ? new ThinCommitOutcomeUnknownError(message)
    : new ThinRemoteError(code, message);
}

/** The connection ended before the server answered. A write may or may not have committed. */
export class ThinConnectionLostError extends Error {
  constructor(
    message = "the connection to the Jazz server ended before it answered",
    options?: ErrorOptions,
  ) {
    super(message, options);
    this.name = "ThinConnectionLostError";
  }
}

/**
 * The request never reached the server: a write didn't commit. The thin
 * runtime ended it before a connection could carry it (it closed, or its Db
 * handed over to the local-first one).
 */
export class ThinRequestNotSentError extends Error {
  constructor(message = "the request never reached the Jazz server", options?: ErrorOptions) {
    super(message, options);
    this.name = "ThinRequestNotSentError";
  }
}

/**
 * The server ends a thin connection's open transactions with it (on a
 * reconnect, including the one a credential renewal takes): their staged
 * writes are gone, and the transaction can only be started again.
 */
export class ThinTransactionLostError extends Error {
  constructor(id: OpenTransactionId) {
    super(
      `transaction ${id} was lost with the connection to the Jazz server; its staged writes were discarded, so start it again`,
    );
    this.name = "ThinTransactionLostError";
  }
}

const DEFAULT_RECONNECT_DELAYS_MS = [250, 500, 1_000, 2_000, 5_000];

/**
 * How long after a keyed write was first sent it may still be sent again
 * (SPEC 8 §8.14). The authority keeps a thin write's dedupe entry for an
 * hour on its own clock, recorded no earlier than the first send, so every
 * resend inside this window still finds it. Past it, a write whose answer
 * was lost ends with its fate unknown.
 */
export const THIN_WRITE_RESEND_WINDOW_MS = 10 * 60_000;

type OneShot = {
  op: ThinRequest;
  resolve(body: ThinBody): void;
  reject(error: Error): void;
  sent: boolean;
  /** A write: its fate is unknown once its connection ends unanswered. */
  write?: boolean;
  /** A write under a `writeKey`: sent again on the next connection when its
   * connection ends unanswered, since the server answers a resend with the
   * first one's outcome instead of writing again. */
  resendable?: boolean;
  /** Sent once and waiting to go out again (see `resendable`). */
  resending?: boolean;
  /** When it was first sent (`Date.now()`): it is sent again only within
   * {@link THIN_WRITE_RESEND_WINDOW_MS} of this. */
  firstSentAt?: number;
  /** Ends it once the window passes while it waits to go out again. */
  windowTimer?: ReturnType<typeof setTimeout>;
};

/** Standalone writes the server dedups by their `writeKey` (SPEC 8 §8.14). */
const RESENDABLE_WRITES = new Set<ThinOp["type"]>([
  "insert",
  "update",
  "upsert",
  "delete",
  "restore",
]);

type LiveQuery = {
  /** The runtime query as the client gave it, for {@link ThinRuntime.liveQueryJsons}. */
  queryJson: string;
  /** Its subscribe request, as the guard admitted it. */
  subscribe: ThinRequest;
  outputColumns: SubscriptionOutputColumns;
  callback?: (result: RuntimeSubscriptionDelta | Error) => void;
  /** The request id it was last opened under, while open on the server. */
  requestId?: number;
  /** Results were delivered before a reconnect: the next opening replaces them. */
  delivered: boolean;
  resetNext: boolean;
};

type OpenTransaction = {
  kind: TransactionKind;
  /** The begin and every staged write: the commit waits for their answers. */
  requests: Promise<ThinBody>[];
  staged: boolean;
  /** Its begin, which reached the server once `sent`. */
  begin: OneShot;
  /** The connection it was begun on ended, and the server abandoned it. */
  lost: boolean;
  /** The rows its staged writes touched. */
  rows: WrittenRow[];
  /** An operation in it was refused here (it touched an encrypted column,
   * or is a branch-view partial-value edit the server does not serve): it
   * can only roll back, and its commit fails with this. */
  refused?: Error;
};

type Write = {
  done: Promise<void>;
  /** Some wait took the outcome; a failure needs no fallback report. */
  observed: boolean;
  /** The server confirmed it. */
  committed: boolean;
  /** It settled: committed, rejected, or given up with its fate unknown. */
  answered: boolean;
  /** The server answered that it committed (set before {@link Write.done} settles). */
  confirmed: boolean;
  /** The rows it wrote on the main branch, for {@link ThinRuntime.handOffWrittenRows}. */
  rows: readonly WrittenRow[];
  /** When it was made, in Unix ms. */
  madeAt: number;
};

/**
 * How {@link ThinRuntime.writesHandedOff} ended: every write handed off, or
 * given up because the link isn't connected, the time ran out, or the
 * runtime closed under them (the app shut its client down).
 */
export type HandOffOutcome = "handed-off" | "not-connected" | "timed-out" | "closed";

/** A row a thin write touched. */
export type WrittenRow = { table: string; id: string };

/** The lead of a policy refusal's message, as the server words it. */
const AUTHORIZATION_DENIED_LEAD = "authorization_denied: ";

/**
 * A policy refusal's detail, as `MutationErrorEvent.detail` carries it: the
 * server's text without its lead. The server keeps that text within what the
 * writer may know (table, operation, check). `undefined` for other failures.
 */
function thinDenialDetail(message: string): string | undefined {
  return message.startsWith(AUTHORIZATION_DENIED_LEAD)
    ? message.slice(AUTHORIZATION_DENIED_LEAD.length)
    : undefined;
}

/**
 * How long the connection may keep failing before the link reports an
 * outage, as the core link does: a short blip never shows as offline.
 */
const OUTAGE_REPORT_MS = 7_500;

/** Committed writes kept for later waits on them. */
const RETAINED_WRITES = 1024;

/**
 * How long the local-first successor's writes wait for this runtime's last
 * writes to be answered and handed off ({@link ThinRuntime.writesHandedOff}):
 * a hand-off read gives up after 5 s, and the write's own answer may take a
 * moment before it.
 */
const HAND_OFF_WAIT_MS = 10_000;

export class ThinRuntime implements Runtime {
  readonly schema: WasmSchema;
  private readonly schemaBytes: Uint8Array;
  private readonly WebSocketImpl?: WebSocketConstructor;
  private readonly reconnectDelaysMs: readonly number[];
  private author: string | undefined;
  private carrier?: WebSocketCarrier;
  /** Joins the current connection's split responses. */
  private parts = new ThinAssembler();
  private url?: string;
  private authJson?: string;
  /** Whether the server took this connection's schema. Live queries and
   * the schema go out right behind the `Hello` (see `open`); other requests
   * only once it is bound. */
  private bound = false;
  /** A planned re-authentication is reconnecting a bound connection (see `lost`). */
  private reauthenticating = false;
  private wanted = false;
  private closed = false;
  private attempt = 0;
  /** Why this runtime stopped for good (a server that can't serve it). */
  private failure: Error | undefined;
  private reconnectTimer?: ReturnType<typeof setTimeout>;
  /** The server refused the credential: nothing reconnects until `updateAuth`. */
  private refused = false;
  /** How the server put that refusal, for the writes it leaves unsent at close. */
  private refusal: Error | undefined;
  /** The connection ended for good (`fatal`, `close`). */
  private stopped = false;
  /** When connecting started failing; cleared once connected or refused. */
  private failingSince?: number;
  private outagePublished = false;
  private readonly outageReportMs: number;
  /** Why the latest connection ended, in the server's words when it said. */
  private lastLostMessage: string | undefined;
  /** The way the link is failing now, to record each failure once. */
  private failingAs: OfflineReason | null = null;
  private lastFailure: LinkFailure | null = null;
  private nextRequestId = 1;
  private readonly oneShots = new Map<number, OneShot>();
  private nextHandle = 1;
  private readonly liveQueries = new Map<number, LiveQuery>();
  private readonly liveByRequest = new Map<number, number>();
  private readonly writes = new Map<string, Write>();
  /** This runtime's writer node: with {@link nextWriteSeq}, each write's
   * `writeKey`. The server commits the write under a node it derives from
   * this one and the session's author, so one node serves every identity
   * the runtime writes as. It is marked as bounding its resends
   * ({@link boundedWriterNode}). */
  private readonly writerNode = bytesToHex(boundedWriterNode());
  private nextWriteSeq = 1;
  /** Writes the server has not answered yet. */
  private unanswered = 0;
  /** Writes the server rejected, and the latest rejection. */
  private rejected = 0;
  private lastRejection: UploadStatus["lastRejection"] = null;
  private readonly syncStatusListeners = new Set<() => void>();
  private readonly transactions = new Map<OpenTransactionId, OpenTransaction>();
  /** Streaming writes still sending their value; each settles once its write is made. */
  private readonly streamsInFlight = new Set<Promise<void>>();
  private mutationErrorCallback?: (event: MutationErrorEvent) => void;
  /** Whether {@link ThinRuntime.mutationErrorCallback} takes handled rejections too. */
  private mutationErrorsIncludeHandled = false;
  private authFailureCallback?: (reason: string) => void;
  private authRestoredCallback?: () => void;
  /** Every request passes it before it is encoded (see `admit`). */
  private readonly guard: EncryptedGuard;
  private readonly addCreatorAsMember: boolean;
  private refusalReason: () => ThinRefusalReason = () => "no-loader";
  private refusalReview?: ThinRefusalReview;

  constructor(schema: WasmSchema, options: ThinRuntimeOptions = {}) {
    this.schema = schema;
    this.guard = new EncryptedGuard(schema, () => this.refusalReason());
    this.addCreatorAsMember = options.addCreatorAsMember === true;
    this.schemaBytes = encodeSchema(schema);
    this.WebSocketImpl = options.WebSocket;
    this.reconnectDelaysMs = options.reconnectDelaysMs ?? DEFAULT_RECONNECT_DELAYS_MS;
    this.outageReportMs = options.outageReportMs ?? OUTAGE_REPORT_MS;
    this.author = options.author;
  }

  /**
   * @internal How a refusal of an operation on an encrypted column advises
   * the app: by who opened this runtime's `Db`, and what `review` makes of
   * it, given whether the operation was in a transaction.
   */
  adviseRefusals(reason: () => ThinRefusalReason, review?: ThinRefusalReview): void {
    this.refusalReason = reason;
    this.refusalReview = review;
  }

  // ---- connection -------------------------------------------------------

  connect(url: string, authJson: string): void {
    const changed =
      (this.url !== undefined && url !== this.url) ||
      (this.authJson !== undefined && authJson !== this.authJson);
    this.url = url;
    this.authJson = authJson;
    this.wanted = true;
    // Another server or credential, as for `updateAuth`: the connection
    // bound to the old one goes, and a sent write waiting to go out again
    // ends with its fate unknown instead of being made as someone else.
    if (changed) this.dropConnection(new ThinConnectionLostError());
    // An explicit connect (a reconnect after a refusal or a terminal error)
    // starts over, as the core link does.
    if (!this.closed) this.stopped = false;
    this.failure = undefined;
    this.setRefused(false);
    this.open();
  }

  async disconnect(options?: { rejectWaiters?: boolean }): Promise<void> {
    this.wanted = false;
    this.clearOutage();
    this.dropConnection(
      options?.rejectWaiters === false ? undefined : new ThinConnectionLostError(),
    );
  }

  updateAuth(authJson: string): void {
    this.authJson = authJson;
    this.setRefused(false);
    // The new credential may name another user (a cookie session names
    // none here), as whom a sent write must not be made: one that may have
    // been made ends with its fate unknown, as it did before resends.
    this.dropConnection(new ThinConnectionLostError());
    if (!this.wanted) return;
    // The server binds a connection to the credential it opened with: a new
    // one takes a new connection.
    this.open();
  }

  /**
   * The client's own session: calls naming it are served as this
   * connection, calls naming any other are refused. Set before the client
   * connects and again as its auth changes.
   */
  useSession(session: Session | null): void {
    this.author = session
      ? canonicalAuthorSubject(session.issuer, session.user_id, session.account_id)
      : undefined;
  }

  onAuthFailure(callback: (reason: string) => void): void {
    this.authFailureCallback = callback;
  }

  onAuthRestored(callback: () => void): void {
    this.authRestoredCallback = callback;
  }

  onMutationError(
    callback: (event: MutationErrorEvent) => void,
    options?: MutationErrorListenerOptions,
  ): void {
    this.mutationErrorCallback = callback;
    this.mutationErrorsIncludeHandled = options?.includeHandled === true;
  }

  close(): void {
    this.closed = true;
    this.wanted = false;
    this.stop();
    // Closed while the server refused this client's sign-in (its user's
    // access was revoked, or their session ended, and they signed out):
    // what never reached the server says so, not just that it closed.
    const why = this.refused
      ? `the server refused this client's sign-in (${this.refusal?.message ?? "auth_failed"}), and the thin runtime closed before it signed in again`
      : "the thin runtime is closed";
    const closed = new ThinConnectionLostError(why, {
      cause: new RuntimeClosedError(why),
    });
    this.dropConnection(closed);
    // Nothing connects again: a request not sent yet ends too (a write
    // waiting to go out again with its fate unknown), so a read the app made
    // while the server was down asks the Db's successor instead.
    this.endWaitingRequests(
      closed,
      new ThinRequestNotSentError(
        this.refused
          ? `the request never reached the server: ${why}`
          : "the thin runtime closed before sending the request",
        { cause: closed.cause },
      ),
    );
    for (const live of this.liveQueries.values()) live.callback = undefined;
    this.liveQueries.clear();
  }

  private open(): void {
    if (this.closed || !this.url || this.authJson === undefined || this.carrier) return;
    clearTimeout(this.reconnectTimer);
    this.failingSince ??= Date.now();
    this.parts.reset();
    const carrier = new WebSocketCarrier({
      endpointUrl: this.url,
      peerIdentity: peerIdentityForWebSocketAuth(
        this.authJson,
        this.author === undefined ? runtimeRandomBytes(16) : new TextEncoder().encode(this.author),
      ),
      // Offered so the server's answer says whether it decodes the text
      // prefix/suffix predicates (`refuseUnservedAffix`).
      features:
        FEATURE_THIN_RESULTS |
        FEATURE_THIN_VIEW_PARTIAL_UPDATES |
        FEATURE_TEXT_AFFIX_PREDICATES |
        FEATURE_NULL_DEFAULTS,
      authJson: this.authJson,
      WebSocket: this.WebSocketImpl,
      onFrame: (frame) => this.receive(carrier, frame),
      // The server's planned re-authentication, and a refusal of an admitted
      // session (`jazz.revokeUser`), arrive as an error on an open connection,
      // ahead of its close: handle it as the connection's end, so a refusal
      // says why (`revoked`) rather than reading as a dropped connection.
      onError: (error) => {
        if (
          isReauthenticateWireError(error) ||
          wireAuthFailureReason(error) ||
          error.code === "unsupported_feature"
        )
          this.lost(carrier, error);
      },
      onTerminal: (error) => this.lost(carrier, error),
    });
    this.carrier = carrier;
    // Pipelined: the schema and the app's live queries go out right behind
    // the `Hello`, without waiting for the server's or for the schema's
    // answer. The server reads them only once it admitted this connection,
    // in order, so each live query resolves against the schema just before
    // it; a connection it refuses never reads them (SPEC §8.1.2, §8.14).
    // The first results then arrive one round trip after the socket opens,
    // not three. Refused or lost, nothing sent ahead took effect: the next
    // connection sends it all again.
    this.bindSchema(carrier);
    for (const live of this.liveQueries.values()) if (live.callback) this.openLive(live);
    void carrier.ready().then(
      (negotiation) => {
        if (this.carrier !== carrier) return;
        if ((negotiation.features & FEATURE_THIN_RESULTS) === 0) {
          this.fatal(new Error("this Jazz server does not serve thin clients"));
        }
      },
      () => {
        // `onTerminal` reports why.
      },
    );
  }

  private bindSchema(carrier: WebSocketCarrier): void {
    const id = this.nextRequestId++;
    const request = this.admit({ type: "schema", schema: this.schemaBytes });
    this.oneShots.set(id, {
      op: request,
      sent: true,
      resolve: (body) => {
        if (this.carrier !== carrier) return;
        if (body.type === "error") {
          this.fatal(new ThinRemoteError(body.code, body.message));
          return;
        }
        this.attempt = 0;
        this.bound = true;
        this.reauthenticating = false;
        this.refused = false;
        this.refusal = undefined;
        // Admitted: whatever refused the credential before holds no more.
        this.authRestoredCallback?.();
        this.stopped = false;
        this.clearOutage();
        this.notifySyncStatus();
        // Live queries opened since went out ahead already (`executeSubscription`).
        for (const live of this.liveQueries.values()) {
          if (live.callback && live.requestId === undefined) this.openLive(live);
        }
        for (const [requestId, oneShot] of this.oneShots) {
          if (!oneShot.sent) this.transmit(requestId, oneShot);
        }
      },
      // A connection that ends before the answer is retried as a whole.
      reject: () => undefined,
    });
    this.sendFrame(carrier, encodeAdmittedThinRequest(id, request), (bytes) => {
      this.oneShots.delete(id);
      this.fatal(tooLarge("schema", bytes));
    });
  }

  /** Send `frame`, in parts when it is over a wire frame; `tooLarge`
   * instead past what one request takes. */
  private sendFrame(
    carrier: WebSocketCarrier | undefined,
    frame: Uint8Array,
    refused: (bytes: number) => void,
  ): boolean {
    const frames = thinWireFrames(frame);
    if (frames === null) {
      refused(frame.byteLength);
      return false;
    }
    // Parts of one frame go back to back, and every frame in the order sent,
    // also before the server's `Hello` (see `open`).
    carrier?.sendAhead(frames);
    return true;
  }

  private lost(carrier: WebSocketCarrier, error: WireError): void {
    if (this.carrier !== carrier) return;
    const lostError = new ThinConnectionLostError(`${error.code}: ${error.message}`);
    const wasBound = this.bound;
    this.lastLostMessage = error.message;
    // A planned swap that ends any other way is reported as that ending.
    this.reauthenticating = false;
    const kind = classifyWireLinkFailure(error, wasBound);
    if (kind === "reauthenticate" && wasBound) {
      // The session reached the expiry the app's auth gave it: connect again
      // at once so `authenticate` decides with the current credential. The
      // app keeps seeing a connected link meanwhile; unanswered writes go
      // out again on the new connection.
      this.reauthenticating = true;
      this.dropConnection(lostError, true);
      this.open();
      return;
    }
    // The auth path follows the classification: an `auth_failed` with a retry
    // this client does not know is a refusal it retries, not a refused
    // credential (a reauthenticate before binding is still one).
    const authFailure =
      kind === "authRejected" || kind === "reauthenticate" ? wireAuthFailureReason(error) : null;
    if (authFailure) {
      // Refused before the drop publishes, so the link never reads
      // "connecting" in between.
      this.clearOutage();
      this.refused = true;
      this.refusal = lostError;
      // Writes left unanswered wait for the renewed credential's connection.
      this.dropConnection(lostError, this.wanted && !this.closed && error.retry !== "never");
      this.notifySyncStatus();
      // Nothing reconnects until the credential is renewed (`updateAuth`).
      this.authFailureCallback?.(authFailure);
      return;
    }
    if (kind === "fatal") {
      // Stopped for good: only an explicit connect starts over, and requests
      // waiting for a connection end now. Decided by the code, so a
      // malformed frame that says `later` does not loop.
      this.fatal(lostError);
      return;
    }
    this.dropConnection(lostError, this.wanted && !this.closed);
    // An attempt that fails past the window reports the outage. A server that
    // answered and refused this connection for now (`backpressure` before
    // admission, such as the connection cap per user) is reported at once:
    // there is nothing to wait out, and its message says why.
    if (
      !this.stopped &&
      !this.outagePublished &&
      (kind === "refused" ||
        (this.failingSince !== undefined && Date.now() - this.failingSince >= this.outageReportMs))
    ) {
      this.outagePublished = true;
    }
    this.notifySyncStatus();
    if (!this.wanted || this.closed) return;
    // The thin client keeps its own delays rather than the link's policy, but
    // spreads them as the link does (equal jitter, within [d/2, d]), so
    // clients dropped together do not reconnect together.
    const delays = this.reconnectDelaysMs;
    const ceiling = delays[Math.min(this.attempt, delays.length - 1)] ?? 1_000;
    const delay = ceiling / 2 + Math.random() * (ceiling / 2);
    this.attempt += 1;
    this.reconnectTimer = setTimeout(() => this.open(), delay);
  }

  /** Close the connection; requests already sent fail with `error`, live queries reopen later.
   * With `resend`, a write under a `writeKey` the connection left unanswered
   * waits for the next connection instead, and goes out again in order. */
  private dropConnection(
    error: Error | undefined,
    resend = false,
    /** What a sent write ends with, when not `error`: it may have committed. */
    sentWriteError: Error | undefined = error,
  ): void {
    clearTimeout(this.reconnectTimer);
    const carrier = this.carrier;
    this.carrier = undefined;
    if (this.bound) {
      this.bound = false;
      this.notifySyncStatus();
    }
    carrier?.close();
    for (const live of this.liveQueries.values()) {
      if (live.requestId !== undefined) this.liveByRequest.delete(live.requestId);
      live.requestId = undefined;
      if (live.delivered) live.resetNext = true;
    }
    // The server abandoned every transaction begun on this connection.
    const lost = new Set<OpenTransactionId>();
    for (const [id, transaction] of this.transactions) {
      if (transaction.begin.sent && !transaction.lost) {
        // Kept, so its handle's commit says it was lost, but without its
        // staged writes' answers.
        transaction.lost = true;
        transaction.requests = [];
        lost.add(id);
      }
    }
    for (const [id, oneShot] of this.oneShots) {
      const transaction = transactionOf(oneShot.op);
      if (transaction !== undefined && lost.has(transaction)) {
        this.oneShots.delete(id);
        oneShot.reject(new ThinTransactionLostError(transaction));
        continue;
      }
      // Requests not sent yet wait for the next connection, and so does a
      // write sent once, unless this drop ends its resends.
      if (!oneShot.sent && !(oneShot.resending && !resend)) continue;
      if (oneShot.sent && resend && oneShot.resendable && !resendWindowPassed(oneShot)) {
        oneShot.sent = false;
        oneShot.resending = true;
        this.endAtResendWindow(id, oneShot);
        continue;
      }
      if (oneShot.sent && resend && oneShot.resendable) {
        this.oneShots.delete(id);
        oneShot.reject(resendWindowEnded(error));
        continue;
      }
      this.oneShots.delete(id);
      if (error) oneShot.reject(oneShot.write ? (sentWriteError ?? error) : error);
      // A sent write is never sent again after an explicit disconnect: it may
      // have committed, so it ends with its fate unknown. (A sent read is
      // dropped unanswered, as before.)
      else if (oneShot.write) oneShot.reject(new ThinConnectionLostError());
    }
  }

  private fatal(error: Error): void {
    this.wanted = false;
    this.failure = error;
    this.lastLostMessage = error.message;
    this.stop();
    // A write the server may have taken ends with its fate unknown, not as
    // the server's rejection of it.
    this.dropConnection(error, false, unknownOutcome(error));
    // Requests not sent yet would wait for a connection that never comes.
    this.endWaitingRequests(error);
    for (const live of this.liveQueries.values()) live.callback?.(error);
  }

  /**
   * End every request still waiting for a connection. A write sent once and
   * waiting to go out again ends with its fate unknown, as it may have
   * committed; one never sent with {@link ThinRequestNotSentError}, as it
   * certainly didn't. Any other request ends with `notSent`.
   */
  private endWaitingRequests(error: Error, notSent: Error = error): void {
    for (const [id, oneShot] of this.oneShots) {
      this.oneShots.delete(id);
      if (oneShot.resending) oneShot.reject(unknownOutcome(error));
      else if (oneShot.write && !(notSent instanceof ThinRequestNotSentError))
        oneShot.reject(
          new ThinRequestNotSentError(`the request never reached the server: ${error.message}`, {
            cause: error,
          }),
        );
      else oneShot.reject(notSent);
    }
  }

  /**
   * @internal Its Db handed over to a successor: end the reads (outside a
   * transaction) not sent yet, and any made from now on, with
   * {@link RuntimeClosedError} as their cause,
   * so each asks the successor instead of waiting for this runtime's server.
   * Writes stay, to upload once it answers.
   */
  endUnsentReads(): void {
    // A read that reaches this runtime later (it was still on its way when
    // the Db handed over) ends the same way.
    this.handedOver = true;
    for (const [id, oneShot] of this.oneShots) {
      if (oneShot.sent || !endsAtHandOver(oneShot.op)) continue;
      this.oneShots.delete(id);
      oneShot.reject(handedOver());
    }
  }

  /** Set by {@link endUnsentReads}. */
  private handedOver = false;

  // ---- requests ---------------------------------------------------------

  /**
   * Classify `request` and encode it: the only way to make a request this
   * runtime sends. One that touches an encrypted column throws here,
   * before anything is encoded, queued or recorded, and an open
   * transaction it belongs to can then only roll back.
   */
  private admit(request: BeginStreamDescription): { request: ThinRequest; stream: AdmittedStream };
  private admit(request: ThinRequestDescription): ThinRequest;
  private admit(request: ThinRequestDescription | BeginStreamDescription) {
    try {
      return request.type === "beginStream" ? this.guard.admit(request) : this.guard.admit(request);
    } catch (error) {
      if (error instanceof EncryptionNeedsLocalFirstError) {
        const id = (request as { transaction?: unknown }).transaction;
        const transaction =
          typeof id === "string" ? this.transactions.get(id as OpenTransactionId) : undefined;
        const refusal = this.refusalReview?.(error, typeof id === "string") ?? error;
        if (transaction) transaction.refused ??= refusal;
        throw refusal;
      }
      throw error;
    }
  }

  private request(op: ThinRequest, id = this.nextRequestId++): Promise<ThinBody> {
    return this.requestWith(op, id).answer;
  }

  /** {@link request}, with the request's own record. */
  private requestWith(
    op: ThinRequest,
    id = this.nextRequestId++,
  ): { answer: Promise<ThinBody>; oneShot?: OneShot } {
    if (this.closed)
      return {
        answer: Promise.reject(new RuntimeClosedError("the thin runtime is closed")),
      };
    // Handed over first: the successor serves a read even after a failure here.
    if (this.handedOver && endsAtHandOver(op)) return { answer: Promise.reject(handedOver()) };
    if (this.failure) return { answer: Promise.reject(this.failure) };
    let oneShot: OneShot | undefined;
    const answer = new Promise<ThinBody>((resolve, reject) => {
      oneShot = { op, resolve, reject, sent: false };
      this.oneShots.set(id, oneShot);
      if (this.bound) this.transmit(id, oneShot);
    })
      .finally(() => clearTimeout(oneShot?.windowTimer))
      .then((body) => {
        if (body.type === "error") throw thinRemoteError(body.code, body.message);
        return body;
      });
    return { answer, oneShot };
  }

  /** `refusal`, noted on open transaction `id` (if it names one) as an
   * encrypted refusal is: the transaction can then only roll back, even if
   * the caller catches the refusal. */
  private refuseInTransaction(id: string | undefined, refusal: Error): Error {
    const transaction = id ? this.transactions.get(id as OpenTransactionId) : undefined;
    if (transaction) transaction.refused ??= refusal;
    return refusal;
  }

  /** Refuses, unsent, a read using a text prefix/suffix predicate when this
   * connection's server answered without `FEATURE_TEXT_AFFIX_PREDICATES`:
   * it could not decode it. Before the server's answer is known, the read
   * goes out, and a server that can't decode it refuses that request alone. */
  private refuseUnservedAffix(queryJson: string): void {
    const features = this.carrier?.features;
    if (features === undefined || (features & FEATURE_TEXT_AFFIX_PREDICATES) !== 0) return;
    if (!queryUsesTextAffix(JSON.parse(queryJson))) return;
    throw new ThinRemoteError(
      "Query",
      "a starts/ends-with predicate: not supported yet by this server",
    );
  }

  /** Whether this connection's server serves branch-view partial-value
   * updates (`FEATURE_THIN_VIEW_PARTIAL_UPDATES`). */
  private servesViewPartialUpdates(): boolean {
    return ((this.carrier?.features ?? 0) & FEATURE_THIN_VIEW_PARTIAL_UPDATES) !== 0;
  }

  private transmit(id: number, oneShot: OneShot): void {
    // A server without the op cannot decode it and would drop the link, so a
    // branch-view partial-value edit is refused here instead, unsent.
    if (oneShot.op.type === "updateLargeValuesWithOptions" && !this.servesViewPartialUpdates()) {
      this.oneShots.delete(id);
      oneShot.reject(
        this.refuseInTransaction(transactionOf(oneShot.op), viewPartialUpdatesUnsupported()),
      );
      return;
    }
    // Past its window, a resend could find its dedupe entry gone and be
    // written again: it ends with its fate unknown instead.
    if (oneShot.resending && resendWindowPassed(oneShot)) {
      this.oneShots.delete(id);
      oneShot.reject(resendWindowEnded());
      return;
    }
    const sent = this.sendFrame(
      this.carrier,
      encodeAdmittedThinRequest(id, oneShot.op),
      (bytes) => {
        // Refused here: the server would refuse it.
        this.oneShots.delete(id);
        oneShot.reject(tooLarge(oneShot.op.type, bytes));
      },
    );
    if (sent) {
      oneShot.sent = true;
      oneShot.firstSentAt ??= Date.now();
      clearTimeout(oneShot.windowTimer);
    }
  }

  /** End `oneShot`, waiting to go out again, once its resend window passes
   * (it may wait offline far longer). */
  private endAtResendWindow(id: number, oneShot: OneShot): void {
    clearTimeout(oneShot.windowTimer);
    const left = (oneShot.firstSentAt ?? Date.now()) + THIN_WRITE_RESEND_WINDOW_MS - Date.now();
    oneShot.windowTimer = setTimeout(
      () => {
        if (this.oneShots.get(id) !== oneShot || oneShot.sent) return;
        this.oneShots.delete(id);
        oneShot.reject(resendWindowEnded());
      },
      Math.max(0, left),
    );
  }

  private receive(carrier: WebSocketCarrier, piece: Uint8Array): void {
    if (this.carrier !== carrier) return;
    let response: ReturnType<typeof decodeThinResponse>;
    try {
      let frame = piece;
      if (ThinAssembler.isPart(piece)) {
        const joined = this.parts.push(piece);
        if (joined === undefined) return;
        frame = joined;
      } else if (this.parts.joining) {
        throw new Error("a thin frame arrived inside a split one");
      }
      if (!isThinResponse(frame)) return;
      response = decodeThinResponse(frame);
    } catch (error) {
      // The server broke the framing: start over on a new connection.
      this.parts.reset();
      this.lost(carrier, {
        code: "MalformedFrame",
        retry: "later",
        message: error instanceof Error ? error.message : String(error),
      });
      return;
    }
    const { id, body } = response;
    const handle = this.liveByRequest.get(id);
    if (handle !== undefined) {
      this.receiveLive(handle, id, body);
      return;
    }
    const oneShot = this.oneShots.get(id);
    if (!oneShot) return;
    this.oneShots.delete(id);
    oneShot.resolve(body);
  }

  // ---- reads ------------------------------------------------------------

  /**
   * Every read and write runs as this connection's session. The client
   * names its own session with each call; another one (a trusted backend
   * acting for a user, `db.forSession(other)`) is refused rather than
   * silently served as this one. A connection that does not know its
   * author (a cookie session) refuses any session named explicitly.
   */
  private refuseOtherSession(sessionJson: string | null | undefined, operation: string): void {
    if (sessionJson == null) return;
    type SessionJson = {
      issuer?: string;
      user_id?: string;
      account_id?: string;
    };
    // A session, or a write context naming one.
    const parsed = JSON.parse(sessionJson) as SessionJson & {
      session?: SessionJson;
      attribution?: unknown;
    };
    if (parsed.attribution != null) {
      throw new Error(`${operation} failed: attributed writes are not supported in thin mode`);
    }
    const session = parsed.session ?? parsed;
    if (session.user_id === undefined) return;
    const author = session.issuer
      ? canonicalAuthorSubject(session.issuer, session.user_id, session.account_id)
      : undefined;
    if (this.author === undefined || author !== this.author) {
      throw new Error(
        `${operation} failed: reading or writing as another session is not supported in thin mode`,
      );
    }
  }

  /** What a write context asks of a thin write. Its session is the connection's. */
  private writeTarget(writeContext: string | null | undefined, operation: string): WriteTarget {
    this.refuseOtherSession(writeContext, operation);
    return {
      operation,
      transaction: txIdFromContext(writeContext),
      branchView: branchViewFromWriteContext(writeContext),
      updatedAtMs: effectiveUpdatedAtMs(writeContext) ?? undefined,
    };
  }

  async query(
    queryJson: string,
    sessionJson?: string | null,
    tier?: string | null,
    optionsJson?: string | null,
  ): Promise<unknown> {
    this.refuseOtherSession(sessionJson, "Query");
    assertSupportedReadOptions(tier, optionsJson);
    assertNoUnsupportedPermissionIntrospection(queryJson);
    this.refuseUnservedAffix(queryJson);
    const coreQueryJson = addNestedOuterColumns(queryJson);
    const transaction = openTransactionIdFromOptions(optionsJson);
    if (transaction) this.openTransaction(transaction, "Query setup");
    const body = await this.request(
      this.admit({
        type: "query",
        queryJson: coreQueryJson,
        options: readOptions(tier, queryIncludesDeleted(coreQueryJson), optionsJson) as object,
        transaction,
      }),
    );
    const pastRead = optionsJson != null && JSON.parse(optionsJson).as_of_ms !== undefined;
    // A server too old to read the past answers with the present: refused.
    if (body.type !== (pastRead ? "pastRows" : "rows")) {
      throw new Error(
        pastRead && body.type === "rows"
          ? "The server did not answer this read as of a past time: it may be too old to support asOf."
          : `unexpected answer to a query: ${body.type}`,
      );
    }
    const projected = subscriptionOutputColumns(coreQueryJson, this.schema).rootColumns;
    const rows =
      queryHasArraySubqueries(coreQueryJson) || body.relation
        ? rowsFromRelationSnapshot(readRelationSnapshot(body.rows), this.schema, projected)
        : rowsFromBatches(readRowBatches(body.rows), this.schema, projected);
    return body.type === "pastRows" ? withAnsweredAt(rows, body.answeredAt) : rows;
  }

  createSubscription(
    queryJson: string,
    sessionJson?: string | null,
    tier?: string | null,
    optionsJson?: string | null,
  ): number {
    this.refuseOtherSession(sessionJson, "Subscription");
    assertSupportedReadOptions(tier, optionsJson);
    assertNoUnsupportedPermissionIntrospection(queryJson);
    this.refuseUnservedAffix(queryJson);
    const subscribe = this.admit({
      type: "subscribe",
      queryJson,
      options: readOptions(tier, queryIncludesDeleted(queryJson), optionsJson) as object,
    });
    const handle = this.nextHandle++;
    this.liveQueries.set(handle, {
      queryJson,
      subscribe,
      outputColumns: subscriptionOutputColumns(queryJson, this.schema),
      delivered: false,
      resetNext: false,
    });
    return handle;
  }

  executeSubscription(
    handle: number,
    onUpdate: (result: RuntimeSubscriptionDelta | Error) => void,
  ): void {
    const live = this.liveQueries.get(handle);
    if (!live) return;
    if (live.callback) throw new Error("Subscription has already been activated");
    live.callback = onUpdate;
    // Behind the schema, also while its answer is on its way (see `open`).
    if (this.carrier) this.openLive(live);
  }

  /** @internal The runtime queries the app is subscribed to now, for an upgrade to warm. */
  liveQueryJsons(): string[] {
    return [...this.liveQueries.values()]
      .filter((live) => live.callback !== undefined)
      .map((live) => live.queryJson);
  }

  unsubscribe(handle: number): void {
    const live = this.liveQueries.get(handle);
    if (!live) return;
    this.liveQueries.delete(handle);
    live.callback = undefined;
    if (live.requestId === undefined) return;
    this.liveByRequest.delete(live.requestId);
    const unsubscribe = this.admit({ type: "unsubscribe", subscription: live.requestId });
    if (this.bound) {
      void this.request(unsubscribe).catch(() => {
        // The connection ended: the server closed the live query with it.
      });
    } else if (this.carrier) {
      // Opened ahead of the schema's answer: closed the same way, right
      // behind it. Nobody waits for the answer (its id is unknown here),
      // and a connection that ends first took the live query with it.
      const id = this.nextRequestId++;
      this.sendFrame(this.carrier, encodeAdmittedThinRequest(id, unsubscribe), () => undefined);
    }
  }

  private openLive(live: LiveQuery): void {
    const id = this.nextRequestId++;
    const handle = [...this.liveQueries].find(([, candidate]) => candidate === live)?.[0];
    if (handle === undefined) return;
    live.requestId = id;
    this.liveByRequest.set(id, handle);
    this.sendFrame(this.carrier, encodeAdmittedThinRequest(id, live.subscribe), (bytes) => {
      this.liveByRequest.delete(id);
      live.requestId = undefined;
      this.receiveLive(handle, id, {
        type: "error",
        code: "TooLarge",
        message: tooLarge("subscribe", bytes).message,
      });
    });
  }

  private receiveLive(handle: number, requestId: number, body: ThinBody): void {
    const live = this.liveQueries.get(handle);
    if (!live?.callback) return;
    if (body.type === "event") {
      const reset = body.reset || live.resetNext;
      live.resetNext = false;
      live.delivered = true;
      const delta = decodeSubscriptionDelta(
        readNativeSubscriptionDelta(new PostcardReader(body.delta)),
        this.schema,
        reset,
        live.outputColumns,
      );
      live.callback(delta);
      return;
    }
    // Anything else ends the live query on the server. The app still wants
    // it (an unsubscribe forgets the request first), so it hears why.
    this.liveByRequest.delete(requestId);
    live.requestId = undefined;
    const callback = live.callback;
    this.liveQueries.delete(handle);
    live.callback = undefined;
    callback(
      body.type === "error"
        ? new ThinRemoteError(body.code, body.message)
        : new ThinRemoteError("Closed", "the Jazz server ended this live query"),
    );
  }

  // ---- writes -----------------------------------------------------------

  insert(
    table: string,
    values: InsertValues,
    writeContext?: string | null,
    objectId?: string | null,
  ): InsertResult {
    const context = this.writeTarget(writeContext, "Insert");
    const definition = this.definition(table);
    const id = objectId ?? formatUuid(uuidv7());
    const receipt = this.mutate(context, {
      type: "insert",
      table,
      values,
      creatorMembership: this.addCreatorAsMember && !skipsCreatorMembership(writeContext),
      options: {
        rowId: parseUuid(id),
        branch: context.branchView?.head,
        updatedAtMs: context.updatedAtMs,
      },
    });
    const row = writeRow(table, id, definition.columns, values);
    return { id: row.id, values: row.values, ...receipt };
  }

  update(
    table: string,
    objectId: string,
    values: Record<string, Value>,
    writeContext?: string | null,
  ): MutationResult {
    const context = this.writeTarget(writeContext, "Update");
    this.definition(table);
    return this.mutate(context, {
      type: "update",
      table,
      row: parseUuid(objectId),
      values,
      options: viewOptions(context),
    });
  }

  upsert(
    table: string,
    objectId: string,
    values: InsertValues,
    writeContext?: string | null,
  ): MutationResult {
    const context = this.writeTarget(writeContext, "Upsert");
    this.definition(table);
    return this.mutate(context, {
      type: "upsert",
      table,
      row: parseUuid(objectId),
      values,
      options: viewOptions(context),
    });
  }

  delete(table: string, objectId: string, writeContext?: string | null): MutationResult {
    const context = this.writeTarget(writeContext, "Delete");
    this.definition(table);
    return this.mutate(context, {
      type: "delete",
      table,
      row: parseUuid(objectId),
      options: viewOptions(context),
    });
  }

  restore(
    table: string,
    objectId: string,
    values: InsertValues,
    writeContext?: string | null,
  ): InsertResult {
    const context = this.writeTarget(writeContext, "Restore");
    const definition = this.definition(table);
    const receipt = this.mutate(context, {
      type: "restore",
      table,
      row: parseUuid(objectId),
      values,
      options: {
        branch: context.branchView?.head,
        updatedAtMs: context.updatedAtMs,
      },
    });
    const row = writeRow(table, objectId, definition.columns, values);
    return { id: row.id, values: row.values, ...receipt };
  }

  updateLargeValues(
    table: string,
    objectId: string,
    values: Record<string, Value>,
    descriptors: readonly unknown[],
    writeContext?: string | null,
  ): MutationResult {
    const context = this.writeTarget(writeContext, "Update");
    this.definition(table);
    if (context.branchView && this.bound && !this.servesViewPartialUpdates()) {
      throw this.refuseInTransaction(context.transaction, viewPartialUpdatesUnsupported());
    }
    // Through a branch view the edit travels with its view, as
    // `updateLargeValuesWithOptions`, which only a server that negotiated
    // it is sent (see `transmit`).
    return this.mutate(context, {
      type: "updateLargeValues",
      table,
      row: parseUuid(objectId),
      values,
      descriptors,
      updatedAtMs: context.updatedAtMs,
      ...(context.branchView ? { options: viewOptions(context) } : {}),
    });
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
    const running = this.runStreamingMutation(
      mutation,
      table,
      values,
      column,
      source,
      writeContext,
      objectId,
    );
    // Until its value is sent and its write made, a graceful shutdown (the
    // drain after the local-first upgrade) waits for it: see
    // `waitForPendingWrites`.
    const settled = running.then(
      () => undefined,
      () => undefined,
    );
    this.streamsInFlight.add(settled);
    void settled.then(() => this.streamsInFlight.delete(settled));
    return running;
  }

  private async runStreamingMutation(
    mutation: StreamingMutationKind,
    table: string,
    values: InsertValues,
    column: string,
    source: StreamingValueSource,
    writeContext?: string | null,
    objectId?: string | null,
  ): Promise<StreamingInsertResult> {
    const operation =
      mutation === "insert" ? "Insert" : mutation === "update" ? "Update" : "Upsert";
    const context = this.writeTarget(writeContext, operation);
    const transaction = context.transaction
      ? this.openTransaction(context.transaction, operation)
      : undefined;
    const definition = this.definition(table);
    const kind = definition.columns.find((candidate) => candidate.name === column)?.column_type
      .type;
    if (kind !== "Text" && kind !== "Json" && kind !== "Bytea") {
      throw new Error(
        `Streaming insert requires a Text, Json, or Bytea column: ${table}.${column}`,
      );
    }
    const row = objectId ? parseUuid(objectId) : uuidv7();
    const id = this.nextRequestId++;
    const { request: begin, stream } = this.admit({
      type: "beginStream",
      stream: id,
      table,
      row,
      values,
      column,
      mutation,
      creatorMembership: this.addCreatorAsMember && !skipsCreatorMembership(writeContext),
      options: viewOptions(context),
      transaction: context.transaction ?? undefined,
    });
    const begun = this.request(begin, id);
    // Chunks go one window at a time: each waits for the server to apply
    // the one before, which bounds what a slow server buffers.
    // Set when the runtime, not the app's source, failed the stream.
    let runtimeFailed = false;
    const push = async (bytes: Uint8Array) => {
      const windowBytes = 64 * 1024;
      for (let offset = 0; offset < bytes.byteLength; offset += windowBytes) {
        await this.request(
          this.admit({
            type: "streamChunk",
            stream,
            chunk: bytes.subarray(offset, offset + windowBytes),
          }),
        ).catch((error: unknown) => {
          runtimeFailed = true;
          throw error;
        });
      }
    };
    const encoder = new TextEncoder();
    let pendingHighSurrogate = "";
    try {
      await begun.catch((error: unknown) => {
        runtimeFailed = true;
        throw error;
      });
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
          if (text.length > 0) await push(encoder.encode(text));
        } else if (chunk instanceof Uint8Array) {
          if (pendingHighSurrogate) {
            await push(encoder.encode(pendingHighSurrogate));
            pendingHighSurrogate = "";
          }
          await push(chunk);
        } else {
          throw new Error("Streaming insert chunks must be strings or Uint8Array values");
        }
      }
      if (pendingHighSurrogate) await push(encoder.encode(pendingHighSurrogate));
    } catch (error) {
      void this.request(this.admit({ type: "abortStream", stream })).catch(() => undefined);
      // The drain after the upgrade lets a stream finish; only the app
      // shutting the client down (a sign-out, an account switch, a close)
      // ends one. Say so, and that the value was not written: the stream
      // never finished, so nothing committed. (The source's own errors
      // stay as they are. A source that never yields again leaves the
      // stream pending: it ends at the source's next step.)
      if (runtimeFailed && this.closed && this.handedOver)
        throw new ThinConnectionLostError(
          "the thin runtime closed before this stream finished: its Db had upgraded to local-first, and the app then shut the client down (a sign-out, an account switch or a close), so the value was not written. Write it again on the Db now in use.",
          { cause: error },
        );
      throw error;
    }
    const written: WrittenRow[] = context.branchView ? [] : [{ table, id: formatUuid(row) }];
    if (transaction) {
      // The value is staged in the transaction; its commit reports a
      // refusal of the row write.
      transaction.rows.push(...written);
      const staged = this.request(this.admit({ type: "finishStream", stream }));
      transaction.requests.push(staged);
      transaction.staged = true;
      await staged;
      return {
        id: formatUuid(row),
        kind: "staged",
        openTransactionId: context.transaction!,
      };
    }
    return {
      id: formatUuid(row),
      kind: "committed",
      txId: this.write(this.admit({ type: "finishStream", stream }), written),
    };
  }

  // ---- transactions -----------------------------------------------------

  /** @internal Adding a member needs the space table's catalogue identity. */
  memberAddRefusal(table: string): EncryptionNeedsLocalFirstError {
    const refusal = new EncryptionNeedsLocalFirstError({
      reason: this.refusalReason(),
      operation: "members.add",
      table,
    });
    return this.refusalReview?.(refusal, true) ?? refusal;
  }

  beginTransaction(
    kind: TransactionKind,
    id: OpenTransactionId,
    sessionJson?: string | null,
  ): OpenTransactionId {
    this.refuseOtherSession(sessionJson, "Begin transaction");
    if (this.closed)
      throw new Error("Begin transaction failed: the thin runtime is closed", {
        cause: new RuntimeClosedError("the thin runtime is closed"),
      });
    // Its Db handed over: a transaction admitted behind writes made before
    // that begins on the successor instead, after them.
    if (this.handedOver)
      throw new Error("Begin transaction failed: the Db handed over to its local-first successor", {
        cause: new RuntimeClosedError("the thin runtime handed over"),
      });
    if (this.transactions.has(id)) {
      throw new Error(`Begin transaction failed: transaction ${id} has already been opened`);
    }
    // The server binds the transaction to this connection's session.
    const { answer: begun, oneShot: begin } = this.requestWith(
      this.admit({ type: "begin", transaction: id, kind }),
    );
    begun.catch(() => undefined);
    this.transactions.set(id, {
      kind,
      requests: [begun],
      staged: false,
      begin: begin!,
      lost: false,
      rows: [],
    });
    return id;
  }

  hasStagedTransactionWrites(id: OpenTransactionId): boolean | undefined {
    const transaction = this.transactions.get(id);
    // A refused operation leaves something to fail the commit with.
    return transaction ? transaction.staged || transaction.refused !== undefined : undefined;
  }

  transactionRefusal(id: OpenTransactionId): Error | undefined {
    return this.transactions.get(id)?.refused;
  }

  commitTransaction(id: OpenTransactionId): Promise<TxId> {
    const transaction = this.transactions.get(id);
    if (!transaction) {
      throw new Error(
        `Commit transaction failed: Write error: open transaction ${id} has already been completed or was never opened`,
      );
    }
    // An operation in it touched an encrypted column and was refused, even
    // if the app caught that: nothing of it may commit.
    if (transaction.refused) {
      this.transactions.delete(id);
      if (!transaction.lost) {
        void this.request(this.admit({ type: "rollback", transaction: id })).catch(() => undefined);
      }
      return Promise.reject(transaction.refused);
    }
    if (!transaction.staged && transaction.kind === "mergeable") {
      throw new Error(
        "Commit transaction failed: empty mergeable transaction has no committed unit; roll it back instead",
      );
    }
    this.transactions.delete(id);
    if (transaction.lost) return Promise.reject(new ThinTransactionLostError(id));
    // A staged write the server refused outright fails the commit; one its
    // row's state refused is the commit's own rejection, from the server.
    const committed = Promise.all(transaction.requests).then(
      () => this.write(this.admit({ type: "commit", transaction: id }), transaction.rows),
      (error: unknown) => {
        void this.request(this.admit({ type: "rollback", transaction: id })).catch(() => undefined);
        throw error;
      },
    );
    // Until its staged requests are answered the commit is not a write yet:
    // `waitForPendingWrites` (the local-first upgrade's drain, a shutdown
    // that waits for sync) waits for it here, or it would close this runtime
    // under a commit the app already made.
    const committing = committed.then(
      () => undefined,
      () => undefined,
    );
    this.committing.add(committing);
    void committing.finally(() => this.committing.delete(committing));
    return committed;
  }

  /** Commits whose staged requests are still being answered (see {@link commitTransaction}). */
  private readonly committing = new Set<Promise<void>>();

  async rollbackTransaction(id: OpenTransactionId): Promise<boolean> {
    const transaction = this.transactions.get(id);
    if (!transaction) {
      throw new Error(
        `Rollback transaction failed: Write error: open transaction ${id} has already been completed or was never opened`,
      );
    }
    this.transactions.delete(id);
    // The server already abandoned a lost transaction.
    if (transaction.lost) return true;
    await this.request(this.admit({ type: "rollback", transaction: id }));
    return true;
  }

  async captureSnapshot(): Promise<SnapshotRef> {
    const body = await this.request(this.admit({ type: "captureSnapshot" }));
    if (body.type !== "snapshot") {
      throw new Error(`unexpected answer to a snapshot capture: ${body.type}`);
    }
    return parseSnapshotRef(new TextDecoder().decode(body.snapshot));
  }

  private openTransaction(id: OpenTransactionId, operation: string): OpenTransaction {
    const transaction = this.transactions.get(id);
    if (!transaction) {
      throw new Error(
        `${operation} failed: Write error: open transaction ${id} has already been completed or was never opened`,
      );
    }
    if (transaction.lost) throw new ThinTransactionLostError(id);
    return transaction;
  }

  /** A write, staged in its transaction or committed on its own. */
  private mutate(
    context: WriteTarget,
    description: Extract<ThinRequestDescription, { table: string }>,
  ): MutationResult {
    const id = context.transaction;
    const transaction = id ? this.openTransaction(id, context.operation) : undefined;
    const op = this.admit(id ? { ...description, transaction: id } : description);
    const row = writtenRow(context, op);
    if (!id || !transaction) return { kind: "committed", txId: this.write(op, row ? [row] : []) };
    if (row) transaction.rows.push(row);
    const staged = this.request(op);
    staged.catch(() => undefined);
    transaction.requests.push(staged);
    transaction.staged = true;
    return { kind: "staged", openTransactionId: id };
  }

  async waitForTransaction(
    txId: TxId | Promise<TxId>,
    _tier: string,
    options?: RuntimeWriteWaitOptions,
  ): Promise<void> {
    const id = await txId;
    const write = this.writes.get(id);
    if (!write) {
      // Forgotten once committed (see pruneWrites); ids are this runtime's own.
      if (typeof id === "string" && id.startsWith("thin:")) return;
      throw new Error(`unknown thin write ${String(id)}`);
    }
    // The server confirms a thin write only once it committed on the
    // authority, which meets every durability tier.
    const signal = options?.signal;
    signal?.throwIfAborted();
    return new Promise<void>((resolve, reject) => {
      const abort = () => reject(signal?.reason);
      signal?.addEventListener("abort", abort, { once: true });
      void write.done.then(
        () => {
          signal?.removeEventListener("abort", abort);
          resolve();
        },
        (error: unknown) => {
          signal?.removeEventListener("abort", abort);
          // Starting a wait does not observe a write's failure if the wait
          // ended first (e.g. on its timeout). Concurrent waits can still take
          // that outcome; a wait that did so cannot later undo observation.
          if (signal?.aborted) return;
          if (!options?.observeOnly) write.observed = true;
          reject(error);
        },
      );
    });
  }

  private writtenRowsReader: ((rows: readonly WrittenRow[]) => Promise<void>) | undefined;

  /**
   * @internal Hand the rows this runtime writes to `read`, which reads them
   * into the local-first client taking over: from now on each write's rows
   * once the server confirms it, before that write's waits resolve. `read`
   * must give up on its own (offline, a timeout); a failure is ignored.
   * Returns the rows of the writes the server already confirmed, for the
   * caller to read.
   */
  handOffWrittenRows(read: (rows: readonly WrittenRow[]) => Promise<void>): readonly WrittenRow[] {
    this.writtenRowsReader = read;
    return [...this.writes.values()]
      .filter((write) => write.confirmed)
      .flatMap((write) => write.rows);
  }

  /** The upstream link as the app sees it (see `linkStatusFromUpstream`). */
  upstreamLinkStatus(): LinkStatus {
    if (this.stopped) return stoppedLink(this.failure?.message);
    if (this.refused) return offlineLink("auth");
    if (this.bound || this.reauthenticating) return CONNECTED;
    return this.outagePublished ? offlineLink("network") : CONNECTING;
  }

  private setRefused(refused: boolean): void {
    if (!refused) this.refusal = undefined;
    if (this.refused === refused) return;
    this.refused = refused;
    this.notifySyncStatus();
  }

  private clearOutage(): void {
    this.failingSince = undefined;
    this.outagePublished = false;
  }

  private stop(): void {
    this.clearOutage();
    if (this.stopped) return;
    this.stopped = true;
    this.notifySyncStatus();
  }

  /**
   * @internal Its Db handed over to a successor: resolves once everything
   * it was given to write before is answered, a committed write's rows read
   * into the successor by {@link handOffWrittenRows}'s reader, so the
   * successor's store holds them. That is every standalone write, every
   * transaction commit (its staged requests still being answered), and
   * every streaming write still sending its value, which become writes once
   * sent. The successor's writes, by any path, wait for this (see
   * `Db.writeAfterHandOff`): an edit relative to the current value (an
   * `applyDiffs` splice) must apply to the value these writes made, not to
   * the older one the successor read before. A transaction still open here
   * is not waited for: its commit may never come.
   *
   * It doesn't wait while the link isn't connected (the writes then wait for
   * the server, which the successor must not, nor hide its own writes
   * meanwhile), stops waiting when it stops being so or this runtime
   * closes (`"closed"`: the app shut its client down, see
   * `Db.writeAfterHandOff`), and gives up after `timeoutMs`. Giving up with
   * writes still unanswered is reported in the console: the successor's
   * writes then run on what it holds, and one relative to a value those
   * writes changed may fail or land elsewhere.
   */
  async writesHandedOff(timeoutMs = HAND_OFF_WAIT_MS): Promise<HandOffOutcome> {
    const streams = [...this.streamsInFlight];
    const commits = [...this.committing];
    const unanswered = () => [...this.writes.values()].filter((write) => !write.answered);
    if (streams.length === 0 && commits.length === 0 && unanswered().length === 0)
      return "handed-off";
    const stop = new AbortController();
    const handedOff = (async (): Promise<HandOffOutcome> => {
      // A stream or commit becomes a write once sent: wait for it first,
      // then for every write made so far, its own included.
      await Promise.all([...streams, ...commits]);
      await Promise.all(unanswered().map((write) => write.done.catch(() => undefined)));
      return "handed-off";
    })();
    const given = new Promise<HandOffOutcome>((resolve) => {
      const timer = setTimeout(() => resolve("timed-out"), timeoutMs);
      stop.signal.addEventListener("abort", () => clearTimeout(timer), { once: true });
      // Answers come only over a connected link: a lost or failing one
      // (reconnecting, an outage, stopped) won't answer soon.
      const check = () => {
        if (this.closed) resolve("closed");
        else if (this.upstreamLinkStatus().state !== "connected") resolve("not-connected");
      };
      check();
      this.onSyncStatusChange(check, stop.signal);
    });
    const outcome = await Promise.race([handedOff, given]).finally(() => stop.abort());
    if (outcome === "not-connected" || outcome === "timed-out") {
      const left = this.streamsInFlight.size + this.committing.size + unanswered().length;
      if (left > 0)
        console.warn(
          outcome === "timed-out"
            ? `jazz: after the upgrade to the local-first client, its writes waited ${timeoutMs / 1000} s for the thin client's last ${left} write(s) to reach the server, and now run without them. A write relative to a value those change (an applyDiffs splice) may fail with "value range is out of bounds" or apply to the older value. The server is slow to answer: check the connection to it.`
            : `jazz: after the upgrade to the local-first client, the thin client's last ${left} write(s) haven't reached the server (its link isn't connected), so the local-first client's writes run without them. A write relative to a value those change (an applyDiffs splice) may fail with "value range is out of bounds" or apply to the older value.`,
        );
    }
    return outcome;
  }

  /** @internal Stop handing rows to `read` (its upgrade failed), unless another reader took over. */
  stopHandingOffWrittenRows(read: (rows: readonly WrittenRow[]) => Promise<void>): void {
    if (this.writtenRowsReader === read) this.writtenRowsReader = undefined;
  }

  /** How many writes still wait for the server's answer. */
  pendingUploadCount(): number {
    return this.unanswered;
  }

  /** The writes waiting for the server's answer, and what it rejected, for the sync status. */
  uploadStatus(): UploadStatus {
    let oldestPendingAt: number | null = null;
    for (const write of this.writes.values()) {
      if (write.answered) continue;
      if (oldestPendingAt === null || write.madeAt < oldestPendingAt)
        oldestPendingAt = write.madeAt;
    }
    return {
      pending: this.unanswered,
      oldestPendingAt,
      rejected: this.rejected,
      lastRejection: this.lastRejection,
      pendingRevision: 0,
    };
  }

  /** Observe changes of {@link pendingUploadCount} and {@link upstreamLinkStatus}. */
  onSyncStatusChange(listener: () => void, signal: AbortSignal): void {
    if (signal.aborted) return;
    this.syncStatusListeners.add(listener);
    signal.addEventListener("abort", () => this.syncStatusListeners.delete(listener), {
      once: true,
    });
  }

  private notifySyncStatus(): void {
    this.noteLinkFailure();
    for (const listener of [...this.syncStatusListeners]) listener();
  }

  /** The latest time the link failed, and how; it stays after the link recovers. */
  lastLinkFailure(): LinkFailure | null {
    this.noteLinkFailure();
    return this.lastFailure;
  }

  /** Record a failure the first time the link is seen failing that way. */
  private noteLinkFailure(): void {
    const link = this.upstreamLinkStatus();
    const failing = link.state === "offline" ? link.reason : null;
    if (failing === this.failingAs) return;
    this.failingAs = failing;
    const failure = linkFailureOf(link, this.lastLostMessage);
    if (failure) this.lastFailure = failure;
  }

  /**
   * Every write made so far has been answered. Every write is global once
   * answered. With `inFlightStreams`, streaming writes still sending their
   * value finish first, and their writes count too, until that signal
   * aborts: then only the writes made so far count.
   */
  async waitForPendingWrites(
    _tier?: string,
    options: { throughOutage?: boolean; inFlightStreams?: AbortSignal; signal?: AbortSignal } = {},
  ): Promise<void> {
    const answered = (async () => {
      // The drain after the local-first upgrade lets a stream finish rather
      // than closing the connection under it, until the app shuts down.
      const streams = options.inFlightStreams;
      if (streams && !streams.aborted && this.streamsInFlight.size > 0) {
        const ended = new Promise<void>((resolve) =>
          streams.addEventListener("abort", () => resolve(), { once: true }),
        );
        while (!streams.aborted && this.streamsInFlight.size > 0)
          await Promise.race([Promise.all(this.streamsInFlight), ended]);
      }
      // A commit made before this wait becomes a write once its staged
      // requests are answered: it counts as made so far.
      if (this.committing.size > 0) await Promise.all([...this.committing]);
      // Only writes still waiting for their answer, like a local-first client:
      // a rejection the app already had doesn't fail every later wait.
      const dones = [...this.writes.values()]
        .filter((write) => !write.answered)
        .map((write) => write.done);
      // Waiting for sync fails on the server's rejection. A write whose
      // connection ended unanswered is not rejected, and the shutdown drain
      // only waits for every write to be answered.
      const settled: Promise<unknown> = options.throughOutage
        ? Promise.all(
            dones.map((done) =>
              done.catch((error: unknown) => {
                if (error instanceof ThinRemoteError) throw error;
              }),
            ),
          )
        : Promise.allSettled(dones);
      if (options.throughOutage || dones.length === 0) return void (await settled);
      // The upgrade's drain (`inFlightStreams`) runs beside the app, which
      // may still renew a refused credential: it waits through a refusal
      // until the app shuts down (the signal aborts).
      if (streams && !streams.aborted) {
        const stopping = new Promise<false>((resolve) =>
          streams.addEventListener("abort", () => resolve(false), { once: true }),
        );
        if (await Promise.race([settled.then(() => true as const), stopping])) return;
      }
      // A shutdown is final: no new credential comes for a runtime that is
      // stopping, so while the server refuses this client's sign-in (now or
      // once the shutdown started) nothing will answer those writes, and the
      // drain fails instead of waiting for good. (`waitForSync` waits
      // through a refusal, which the app may renew.)
      await this.unlessRefused(settled);
    })();
    const signal = options.signal;
    if (!signal) {
      await answered;
      return;
    }
    signal.throwIfAborted();
    await Promise.race([
      answered,
      new Promise<never>((_, reject) =>
        signal.addEventListener("abort", () => reject(signal.reason), {
          once: true,
        }),
      ),
    ]);
  }

  /** `pending`, failing as soon as the server refuses this client's sign-in. */
  private unlessRefused<T>(pending: Promise<T>): Promise<T> {
    const stop = new AbortController();
    const refused = new Promise<never>((_, reject) => {
      const check = () => {
        if (!this.refused) return;
        stop.abort();
        reject(
          new ThinConnectionLostError(
            `the server refused this client's sign-in (${this.refusal?.message ?? "auth_failed"}), so its writes can't upload`,
            { cause: this.refusal },
          ),
        );
      };
      check();
      this.onSyncStatusChange(check, stop.signal);
    });
    return Promise.race([pending, refused]).finally(() => stop.abort());
  }

  private write(op: ThinRequest, rows: readonly WrittenRow[] = []): TxId {
    const txId = `thin:${this.nextRequestId}` as TxId;
    const write: Write = {
      observed: false,
      committed: false,
      answered: false,
      confirmed: false,
      rows,
      madeAt: Date.now(),
      done: Promise.resolve(),
    };
    // A standalone write goes under this runtime's next write id, so it can
    // be sent again after a lost answer. Ids follow the order writes are
    // made in, which is the order they reach the server, resent or not.
    const resendable = RESENDABLE_WRITES.has(op.type) && "options" in op;
    const sent = resendable
      ? this.guard.keyed(op, { node: this.writerNode, seq: this.nextWriteSeq++ })
      : op;
    const { answer, oneShot } = this.requestWith(sent);
    if (oneShot) {
      oneShot.write = true;
      oneShot.resendable = resendable;
    }
    write.done = answer.then(
      async (body) => {
        if (body.type !== "written") throw new Error(`unexpected answer to a write: ${body.type}`);
        write.confirmed = true;
        // Once handed off, a committed write's rows reach the local-first
        // client before its waits resolve, so its local reads show them.
        const read = this.writtenRowsReader;
        if (read && rows.length > 0) await read(rows).catch(() => undefined);
      },
      (error: unknown) => {
        const failure = error instanceof Error ? error : new Error(String(error));
        // The sync status counts a rejection whether or not a wait takes it.
        if (failure instanceof ThinRemoteError) {
          this.rejected++;
          this.lastRejection = { code: failure.code, message: failure.message, at: Date.now() };
        }
        // A failure is reported once, like a local-first client's rejected
        // write: as handled if a wait observed it, which only listeners that
        // asked for handled ones see. Check after write.done's reactions have
        // let the waits that are still alive take the failure.
        const reportUnobserved = () => {
          // Only the server's answer is a rejection. A write whose
          // connection ended unanswered may have committed: its fate is
          // unknown, not rejected.
          const rejected = failure instanceof ThinRemoteError;
          // Never sent: it certainly didn't commit.
          const code = rejected
            ? failure.code
            : failure instanceof ThinRequestNotSentError
              ? "not_sent"
              : "outcome_unknown";
          if (write.observed && !this.mutationErrorsIncludeHandled) return;
          const detail = rejected ? thinDenialDetail(failure.message) : undefined;
          this.mutationErrorCallback?.({
            code,
            reason: failure.message,
            ...(detail === undefined ? {} : { detail }),
            rows: write.rows.map(({ table, id }) => ({ table, id })),
            handled: write.observed,
            transaction: {
              transactionId: txId,
              kind: "mergeable",
              sealed: true,
              latestSettlement: rejected
                ? {
                    kind: "rejected",
                    transactionId: txId,
                    code,
                    reason: failure.message,
                  }
                : { kind: "missing", transactionId: txId },
            },
          });
        };
        void write.done.catch(() => queueMicrotask(reportUnobserved));
        throw failure;
      },
    );
    // An unobserved failure is reported above, not as an unhandled rejection.
    write.done.catch(() => undefined);
    this.unanswered++;
    this.notifySyncStatus();
    void write.done
      .catch(() => undefined)
      .then(() => {
        write.answered = true;
        this.unanswered--;
        this.notifySyncStatus();
      });
    write.done.then(
      () => (write.committed = true),
      () => undefined,
    );
    this.writes.set(txId, write);
    this.pruneWrites();
    return txId;
  }

  /**
   * Forget the oldest committed writes beyond {@link RETAINED_WRITES}: a
   * long session makes unboundedly many. A wait on a forgotten write
   * resolves, as every forgotten write committed.
   */
  private pruneWrites(): void {
    if (this.writes.size <= RETAINED_WRITES) return;
    for (const [txId, write] of this.writes) {
      if (this.writes.size <= RETAINED_WRITES) break;
      if (write.committed) this.writes.delete(txId);
    }
  }

  private definition(table: string): (typeof this.schema)[string] {
    const definition = this.schema[table];
    if (!definition) throw new Error(`unknown table ${table}`);
    return definition;
  }
}

type WriteTarget = {
  operation: string;
  transaction?: OpenTransactionId;
  branchView?: EncodedBranchView;
  /** An explicit `$updatedAt`; absent for an ordinary write, which the server stamps. */
  updatedAtMs?: number;
};

function skipsCreatorMembership(writeContext?: string | null): boolean {
  return (
    !!writeContext &&
    (JSON.parse(writeContext) as { addCreatorAsMember?: boolean }).addCreatorAsMember === false
  );
}

/**
 * The main-branch row `op` writes, if any, to hand off. Not a delete: a read
 * of a deleted row brings nothing back.
 */
function writtenRow(context: WriteTarget, op: ThinOp): WrittenRow | undefined {
  if (context.branchView || op.type === "delete" || !("table" in op)) return undefined;
  if (op.type === "insert") {
    const rowId = (op.options as { rowId?: Uint8Array }).rowId;
    return rowId ? { table: op.table, id: formatUuid(rowId) } : undefined;
  }
  return "row" in op && op.row ? { table: op.table, id: formatUuid(op.row) } : undefined;
}

/** The refusal of a branch-view partial-value update by a server that did
 * not negotiate `FEATURE_THIN_VIEW_PARTIAL_UPDATES`. */
function viewPartialUpdatesUnsupported(): Error {
  return new Error(
    "Partial-value updates (applyDiffs, editedFrom) in branch views are not supported by this Jazz server yet.",
  );
}

/** Write options for a write through a branch view. */
function viewOptions(context: WriteTarget): object {
  return {
    head: context.branchView?.head,
    base: context.branchView?.base,
    updatedAtMs: context.updatedAtMs,
  };
}

/**
 * A writer node marked as bounding its resends to
 * {@link THIN_WRITE_RESEND_WINDOW_MS} (SPEC 8 §8.14): the tag `jzRB`, then
 * random bits, as an RFC 9562 version-8 UUID. The authority drops the
 * dedupe entries of only such a writer's writes; an unmarked node (an
 * earlier client's, which may resend any time) keeps them.
 */
/** @internal Exported for its contract test. */
export function boundedWriterNode(): Uint8Array {
  const bytes = runtimeRandomBytes(16);
  bytes.set([0x6a, 0x7a, 0x52, 0x42], 0);
  bytes[6] = (bytes[6]! & 0x0f) | 0x80;
  bytes[8] = (bytes[8]! & 0x3f) | 0x80;
  return bytes;
}

/** A UUIDv7: a millisecond timestamp, then random bits. */
function uuidv7(): Uint8Array {
  const bytes = runtimeRandomBytes(16);
  const now = Date.now();
  bytes[0] = Math.floor(now / 2 ** 40) & 0xff;
  bytes[1] = Math.floor(now / 2 ** 32) & 0xff;
  bytes[2] = Math.floor(now / 2 ** 24) & 0xff;
  bytes[3] = Math.floor(now / 2 ** 16) & 0xff;
  bytes[4] = Math.floor(now / 2 ** 8) & 0xff;
  bytes[5] = now & 0xff;
  bytes[6] = (bytes[6]! & 0x0f) | 0x70;
  bytes[8] = (bytes[8]! & 0x3f) | 0x80;
  return bytes;
}

/** The open transaction a request belongs to, if any. */
function transactionOf(op: ThinOp): OpenTransactionId | undefined {
  const transaction = (op as { transaction?: unknown }).transaction;
  return typeof transaction === "string" ? (transaction as OpenTransactionId) : undefined;
}

/** Whether runtime query JSON uses a `StartsWith`/`EndsWith` predicate
 * anywhere outside a literal value. */
function queryUsesTextAffix(value: unknown): boolean {
  if (Array.isArray(value)) return value.some(queryUsesTextAffix);
  if (typeof value !== "object" || value === null) return false;
  return Object.entries(value).some(
    ([key, child]) =>
      key === "StartsWith" ||
      key === "EndsWith" ||
      (key !== "Literal" && queryUsesTextAffix(child)),
  );
}

/** The local refusal of a request past what one takes. */
function tooLarge(op: string, bytes: number): ThinRemoteError {
  return new ThinRemoteError(
    "TooLarge",
    `this ${op} is ${bytes} bytes, more than the ${MAX_THIN_MESSAGE_BYTES} a thin client ` +
      `sends in one request: write values that large with insertStreaming or updateStreaming`,
  );
}

/**
 * A request its Db's successor serves instead once the Db hands over: a read
 * outside a transaction (`Db.all` asks the successor again). Writes stay, to
 * upload, and so does a snapshot capture, which has no such retry.
 */
function endsAtHandOver(op: ThinOp): boolean {
  return op.type === "query" && transactionOf(op) === undefined;
}

function handedOver(): ThinRequestNotSentError {
  return new ThinRequestNotSentError("the Db handed over to its local-first successor", {
    cause: new RuntimeClosedError("the thin runtime handed over"),
  });
}

/** The error for a write that may have committed before `cause` ended it. */
function unknownOutcome(cause: Error): ThinConnectionLostError {
  return cause instanceof ThinConnectionLostError
    ? cause
    : new ThinConnectionLostError(
        `the connection ended before the server answered: ${cause.message}`,
        { cause },
      );
}

function resendWindowPassed(oneShot: OneShot): boolean {
  return (
    oneShot.firstSentAt !== undefined &&
    Date.now() - oneShot.firstSentAt >= THIN_WRITE_RESEND_WINDOW_MS
  );
}

/** A write whose answer was lost, past its resend window: it may have
 * committed, so its fate is unknown. */
function resendWindowEnded(cause?: Error): ThinConnectionLostError {
  return new ThinConnectionLostError(
    `the connection ended before the server answered, and the write was first sent more than ${
      THIN_WRITE_RESEND_WINDOW_MS / 60_000
    } minutes ago, so it is not sent again: it may or may not have been made`,
    cause ? { cause } : undefined,
  );
}
