import type * as Relay from "jazz-rn/relay";
import type { MutationErrorEvent } from "../runtime/client.js";
import { UnsupportedSnapshotError } from "../runtime/snapshot-ref.js";
import {
  NO_UPLOADS,
  uploadStatusFromCount,
  type Transfer,
  type TransferProgress,
  type UploadStatus,
} from "../runtime/sync-status.js";
import { formatUuid } from "../runtime/hex.js";
import { REACT_NATIVE_UNSUPPORTED_ERROR } from "./errors.js";
import { runtimeClosedError } from "../runtime/native-runtime/native-error-code.js";

// The foreground command vocabulary is owned by jazz-rn. This module is
// internal: no public declaration of jazz-tools reaches it, so applications
// never need the optional jazz-rn peer to type-check.
type ForegroundCommand = Relay.NativeForegroundCommand;
type ForegroundResponse = Relay.NativeForegroundResponse;
type ForegroundMutationKind = Extract<ForegroundCommand, { type: "directMutation" }>["mutation"];
type NativeConnectionStatus = Extract<ForegroundResponse, { type: "nativeConnectionStatus" }>;
/** An upstream connection failure other than a refused credential (#4337). */
/**
 * A native upstream failure. `code` is the core's stable error code when the
 * relay refused its upstream (`authority_changed`, say), else null.
 */
export type NativeUpstreamFailure = { reason: string; retrying: boolean; code: string | null };
type ForegroundMutationOptions = {
  rowId?: Uint8Array;
  branch?: unknown;
  head?: unknown;
  base?: unknown;
  updatedAtMs?: number;
  addCreatorAsMember?: boolean;
  author?: Uint8Array;
  attribution?: Uint8Array;
};

export type NativeForegroundRuntime = Relay.NativeForegroundRuntime;
export type NativeForegroundFactory = Relay.NativeForegroundRuntimeFactory;
export type NativeForegroundModule = Pick<
  typeof Relay,
  | "installNativeForegroundRuntime"
  | "encodeNativeForegroundCommand"
  | "decodeNativeForegroundResponse"
>;

/**
 * Narrow NativeDb consumer for the first JSI foreground slice.
 *
 * Rows and subscription deltas stay in the ordinary binding byte format, so
 * NativeRuntimeAdapter remains the sole schema-aware decoder. This is not a
 * second object-shaped database facade and intentionally grows only as the
 * shared Rust command ABI grows.
 */
/**
 * Thin `NativeDb` adapter over the native foreground command ABI.
 *
 * This deliberately contains no row, query, or mutation interpretation: the
 * normal `NativeRuntimeAdapter` owns the public API and existing codecs. A
 * direct mutation is represented by one ordinary native mergeable transaction;
 * explicit public transactions retain their native transaction handle until
 * commit/rollback.
 */
export class NativeForegroundDb {
  /**
   * Only moves forward: `open`, then `storeDeleted` (the relay closed this
   * foreground with its store; the JSI handle is still held), then `closed`
   * (the handle is released).
   */
  private phase: "open" | "storeDeleted" | "closed" = "open";
  private get closed(): boolean {
    return this.phase !== "open";
  }
  private mutationErrorCallback: ((event: MutationErrorEvent) => void) | undefined;
  private authRejectedCallback: ((reason: string) => void) | undefined;
  /** The sequence of the refusal last reported, so each is reported once. */
  private reportedAuthRejection = 0;
  private upstreamFailureCallback: ((failure: NativeUpstreamFailure | null) => void) | undefined;
  /** The upstream failure last reported, so each change is reported once. */
  private reportedUpstreamFailure: { sequence: number; retrying: boolean } | null = null;
  private readonly transactions = new Map<string, NativeForegroundTransaction>();
  /** A native build without the (append-only) slow-query commands. */
  private slowQueryLogUnsupported = false;
  private pendingUploadCountUnsupported = false;
  private uploadStatusUnsupported = false;
  private pendingUploadRowsUnsupported = false;
  /** A native build without the (append-only) transfer commands. */
  private transfersUnsupported = false;
  private readonly transferListeners = new Map<number, (transfers: Transfer[]) => void>();
  /** The values whose downloads are watched ({@link watchDownload}), by key. */
  private readonly watchedDownloads = new Map<string, WatchedDownload>();
  /** Each watch's value key, by watch id. */
  private readonly downloadWatches = new Map<number, string>();
  private nextDownloadWatch = 0;
  private nextTransferListener = 0;
  /**
   * A tick failure met while an encryption call waited. The call is not its
   * owner, so the next `tick()` (the core's own driver) throws it, or the
   * next tick of an operation that was already pending when it happened
   * (`at`): one admitted after it never sees it.
   */
  private heldTickFailure: { error: unknown; at: number } | undefined;
  /** Counts held tick failures; an operation notes it when admitted. */
  private tickFailures = 0;

  constructor(
    private readonly runtime: NativeForegroundRuntime,
    private readonly commands: NativeForegroundModule,
  ) {}

  private tickScheduler: ((first: Error | string | null, second?: string) => void) | undefined;
  private storeWake: ((wake: string) => void) | null = null;
  private wakeRegistered = false;
  private encryptionOpening: Promise<void> | undefined;
  private advanceEncryptionOpen: (() => void) | undefined;

  setTickScheduler(callback: (first: Error | string | null, second?: string) => void): void {
    this.tickScheduler = callback;
    this.registerWakeScheduler();
  }

  get supportsEncryptionStateWake(): boolean {
    return this.runtime.supportsEncryptionStateWake === true;
  }

  get setStoreWake(): ((callback: ((wake: string) => void) | null) => void) | undefined {
    if (this.runtime.supportsStoreWake !== true || !this.runtime.setTickScheduler) return undefined;
    return (callback) => {
      this.storeWake = callback;
      if (callback) this.registerWakeScheduler();
    };
  }

  private registerWakeScheduler(): void {
    if (this.wakeRegistered) return;
    if (!this.runtime.setTickScheduler) {
      throw new Error(
        "React Native native foreground runtime does not expose owner wake scheduling",
      );
    }
    this.runtime.setTickScheduler((urgency) => {
      // A CallInvoker task can already have crossed into JS at teardown.
      if (this.closed) return;
      if (urgency === "encryption-state") {
        this.storeWake?.(urgency);
        return;
      }
      if (urgency === "immediate") this.storeWake?.(urgency);
      this.tickScheduler?.(urgency);
    });
    this.wakeRegistered = true;
  }

  onMutationError(callback: (event: MutationErrorEvent) => void): void {
    this.assertOpen();
    this.mutationErrorCallback = callback;
  }

  /**
   * Observe the upstream refusing the scope's credential. The refusal is auth
   * state, not a failed tick: local ticks keep running, and the tick that
   * first sees a refusal reports it once, so the app can renew the
   * credential (#4248, #4296).
   */
  onAuthRejected(callback: (reason: string) => void): void {
    this.assertOpen();
    this.authRejectedCallback = callback;
  }

  /**
   * Observe the scope's upstream connection failing for a reason other than
   * its credential, and recovering (`null`). A failure is connection state,
   * not a failed tick: local ticks keep running (#4337).
   */
  onUpstreamFailure(callback: (failure: NativeUpstreamFailure | null) => void): void {
    this.assertOpen();
    this.upstreamFailureCallback = callback;
  }

  all(
    query: Uint8Array,
    opts: unknown,
    openTransactionId?: string,
  ): Uint8Array | PendingForegroundRows {
    const transaction =
      openTransactionId === undefined
        ? undefined
        : this.openTransaction(openTransactionId, "read").handle;
    // No tick here: the native relay owner applies admitted writes and pumps
    // on its own thread. The read is fenced natively behind every write
    // admitted before it, so it resolves (possibly as pending) with them.
    const response = this.execute({
      type: "all",
      query,
      optionsJson: JSON.stringify(opts ?? {}),
      transaction,
    });
    if (response.type === "rows") {
      if (response.unreadable === undefined && response.answeredAt === undefined)
        return response.rows;
      // Answered as a done read, so the rows it left out, and where a read of
      // the past was answered, reach the runtime (as a pending napi read
      // carries them).
      const { rows, unreadable, answeredAt } = response;
      return {
        poll: () => rows,
        cancel: () => {},
        unreadable: () => unreadable ?? null,
        answeredAt: () => answeredAt ?? null,
      };
    }
    if (response.type === "operationError") throw foregroundOperationError(response);
    if (response.type === "pending") return this.pendingRows(response.operation);
    return unexpected("all", response.type);
  }

  captureSnapshot(): Uint8Array | { poll(): Uint8Array | null; cancel(): void } {
    this.assertOpen();
    if (this.runtime.supportsSnapshotCapture !== true) {
      throw new UnsupportedSnapshotError(
        "Capturing snapshots requires a newer Jazz native build; rebuild the native app to use captureSnapshot()",
      );
    }
    const response = this.execute({ type: "captureSnapshot" });
    if (response.type === "operationError") throw foregroundOperationError(response);
    if (response.type === "rows") return response.rows;
    if (response.type === "pending") return this.pendingRows(response.operation);
    return unexpected("captureSnapshot", response.type);
  }

  // The shared mutation adapter needs one exact local row, without coverage
  // registration or hydration, to merge staged patches synchronously.
  localCurrentRow(table: string, rowId: Uint8Array): Uint8Array {
    const response = this.execute({ type: "localCurrentRow", table, rowId });
    if (response.type === "operationError") throw foregroundOperationError(response);
    if (response.type !== "rows") return unexpected("localCurrentRow", response.type);
    return response.rows;
  }

  subscribe(query: Uint8Array, opts: unknown): NativeForegroundSubscription {
    // Fenced natively like `all()`: the first frame reflects earlier writes.
    const response = this.execute({
      type: "subscribe",
      query,
      optionsJson: JSON.stringify(opts ?? {}),
    });
    if (response.type === "operationError") throw foregroundOperationError(response);
    if (response.type !== "subscribed") return unexpected("subscribe", response.type);
    return new NativeForegroundSubscription(response.subscription, this);
  }

  tick(): void {
    this.tickSince(-1);
  }

  /**
   * A tick for an operation admitted when `since` tick failures had been
   * held: a held failure is thrown only if it happened after that, while
   * the operation was pending. One from before it began stays held.
   */
  private tickSince(since: number): void {
    this.assertOpen();
    const held = this.heldTickFailure;
    if (held && held.at > since) {
      this.heldTickFailure = undefined;
      throw held.error;
    }
    this.driveTick();
  }

  private driveTick(): void {
    this.runtime.tick();
    if (this.transferListeners.size > 0) this.drainTransfers();
    if (this.watchedDownloads.size > 0) this.countDownloads();
    if (!this.mutationErrorCallback && !this.authRejectedCallback && !this.upstreamFailureCallback)
      return;
    // One call drains everything a tick reports.
    const response = this.execute({ type: "drainTickEvents" });
    if (response.type === "operationError") throw foregroundOperationError(response);
    if (response.type !== "tickEvents") return unexpected("drainTickEvents", response.type);
    const rejection = response.authRejection;
    if (rejection && rejection.sequence !== this.reportedAuthRejection) {
      this.reportedAuthRejection = rejection.sequence;
      queueMicrotask(() => {
        if (!this.closed) this.authRejectedCallback?.(rejection.reason);
      });
    }
    const failure = response.upstreamFailure;
    const reported = this.reportedUpstreamFailure;
    if (
      failure
        ? failure.sequence !== reported?.sequence || failure.retrying !== reported.retrying
        : reported
    ) {
      this.reportedUpstreamFailure = failure && {
        sequence: failure.sequence,
        retrying: failure.retrying,
      };
      const change = failure && {
        reason: failure.reason,
        retrying: failure.retrying,
        code: failure.code,
      };
      queueMicrotask(() => {
        if (!this.closed) this.upstreamFailureCallback?.(change);
      });
    }
    // The drain claims mutation errors; with no observer they are dropped.
    if (!this.mutationErrorCallback) return;
    const events = JSON.parse(response.eventsJson) as MutationErrorEvent[];
    for (const event of events)
      queueMicrotask(() => {
        if (!this.closed) this.mutationErrorCallback?.(event);
      });
  }

  close(): boolean {
    if (this.phase === "closed") return false;
    const storeDeleted = this.phase === "storeDeleted";
    this.phase = "closed";
    this.advanceEncryptionOpen?.();
    this.transactions.clear();
    if (storeDeleted) {
      // The relay already closed this foreground with its store: only the
      // JSI handle is left to release.
      this.runtime.close();
      return false;
    }
    try {
      const response = this.executeAllowClosed("close");
      if (response.type !== "closed") return unexpected("close", response.type);
      return response.closed;
    } finally {
      // The command owns logical Db closure. The HostObject close releases the
      // JSI handle and is deliberately safe to call after that transition.
      // It must also run when command execution fails (for example, because a
      // platform logout revoked the capability just before this call).
      this.runtime.close();
    }
  }

  /**
   * The slow-query report due now: one line per slow query shape, naming
   * `app`. An older native build without the command reports nothing.
   */
  takeSlowQueryReport(app?: string): string[] {
    if (this.slowQueryLogUnsupported || this.closed) return [];
    let response: ForegroundResponse;
    try {
      response = this.execute({ type: "takeSlowQueryReport", app });
    } catch {
      this.slowQueryLogUnsupported = true;
      return [];
    }
    if (response.type !== "slowQueryReport") {
      this.slowQueryLogUnsupported = true;
      return [];
    }
    return response.lines;
  }

  /**
   * This foreground's uploads. An older native build without the command
   * reports the pending count alone, and one older still reports none.
   */
  uploadStatus(): UploadStatus {
    if (this.closed) return NO_UPLOADS;
    if (this.uploadStatusUnsupported) return uploadStatusFromCount(this.pendingUploadCount());
    let response: ForegroundResponse;
    try {
      response = this.execute({ type: "uploadStatus" });
    } catch (error) {
      // As for the count: only a host that rejects the command lacks it.
      if (rejectsCommand(error)) this.uploadStatusUnsupported = true;
      return this.uploadStatusUnsupported
        ? uploadStatusFromCount(this.pendingUploadCount())
        : NO_UPLOADS;
    }
    if (response.type !== "uploadStatus") {
      this.uploadStatusUnsupported = true;
      return uploadStatusFromCount(this.pendingUploadCount());
    }
    return JSON.parse(response.statusJson) as UploadStatus;
  }

  /**
   * The answer to an append-only transfer command, or `undefined` from an
   * older native build without it (which then is not asked again).
   */
  private transferAnswer(
    command: ForegroundCommand,
    type: "transfers" | "progress",
  ): string | undefined {
    if (this.closed || this.transfersUnsupported) return undefined;
    let response: ForegroundResponse;
    try {
      response = this.execute(command);
    } catch (error) {
      // A native build, or a jazz-rn codec, from before the commands.
      if (rejectsCommand(error) || isUnencodedCommand(error)) {
        this.transfersUnsupported = true;
        return undefined;
      }
      throw error;
    }
    if (response.type === "operationError") throw foregroundOperationError(response);
    if (response.type === "transfers" && type === "transfers") return response.transfersJson;
    if (response.type === "progress" && type === "progress") return response.progressJson;
    this.transfersUnsupported = true;
    return undefined;
  }

  /**
   * Every upload of large values under way, and the few that finished last,
   * then the watched downloads.
   */
  transfers(): Transfer[] {
    const json = this.transferAnswer({ type: "transfers" }, "transfers");
    const uploads = json === undefined ? [] : parseTransfers(json);
    return [...uploads, ...[...this.watchedDownloads.values()].map(downloadTransfer)];
  }

  /** How far one write's upload has got; `null` without large values. */
  transferProgress(txId: string): TransferProgress | null {
    const transfer = this.transfers().find(
      (candidate) => candidate.direction === "upload" && candidate.txId === txId,
    );
    if (!transfer) return null;
    const { totalBytes, doneBytes, state } = transfer;
    return { totalBytes, doneBytes, state };
  }

  /**
   * Call `listener` with the uploads whose progress changed, after each
   * tick that changed some; returns an id for {@link unsubscribeTransfers}.
   */
  subscribeTransfers(listener: (transfers: Transfer[]) => void): number {
    const id = ++this.nextTransferListener;
    this.transferListeners.set(id, listener);
    return id;
  }

  unsubscribeTransfers(id: number): void {
    this.transferListeners.delete(id);
  }

  private drainTransfers(): void {
    const json = this.transferAnswer({ type: "drainTransfers" }, "transfers");
    if (json === undefined) return;
    this.tellTransferListeners(parseTransfers(json));
  }

  private tellTransferListeners(transfers: Transfer[]): void {
    if (transfers.length === 0) return;
    for (const listener of [...this.transferListeners.values()])
      queueMicrotask(() => {
        if (!this.closed) listener(transfers);
      });
  }

  /**
   * Watch the download of the value in `column` of row `rowId` (16 bytes):
   * its progress joins {@link transfers} and the transfer listeners, where
   * it starts at once, then counted again at most every 100 ms after a
   * tick. Returns an id for {@link unwatchDownload}, or `null` for a value
   * held inline (or an older native build).
   */
  watchDownload(table: string, rowId: Uint8Array, column: string): number | null {
    const id = formatUuid(rowId);
    const key = `${table}\u0000${id}\u0000${column}`;
    let watched = this.watchedDownloads.get(key);
    if (!watched) {
      const progress = this.downloadProgress(table, rowId, column);
      if (!progress) return null;
      watched = { table, rowId, id, column, watchers: 0, progress, countedAt: Date.now() };
      this.watchedDownloads.set(key, watched);
    }
    watched.watchers += 1;
    const watch = ++this.nextDownloadWatch;
    this.downloadWatches.set(watch, key);
    this.tellTransferListeners([downloadTransfer(watched)]);
    return watch;
  }

  unwatchDownload(watch: number): void {
    const key = this.downloadWatches.get(watch);
    if (key === undefined) return;
    this.downloadWatches.delete(watch);
    const watched = this.watchedDownloads.get(key);
    if (watched && --watched.watchers === 0) this.watchedDownloads.delete(key);
  }

  /** Count the watched downloads again, at most every 100 ms each, and report what changed. */
  private countDownloads(): void {
    const now = Date.now();
    const changed: Transfer[] = [];
    for (const watched of this.watchedDownloads.values()) {
      if (now - watched.countedAt < 100) continue;
      watched.countedAt = now;
      // A value gone, or now held inline, is done.
      const progress = this.downloadProgress(watched.table, watched.rowId, watched.column) ?? {
        totalBytes: watched.progress.totalBytes,
        doneBytes: watched.progress.totalBytes,
        state: "done" as const,
      };
      const last = watched.progress;
      if (
        progress.totalBytes === last.totalBytes &&
        progress.doneBytes === last.doneBytes &&
        progress.state === last.state
      ) {
        continue;
      }
      watched.progress = progress;
      changed.push(downloadTransfer(watched));
    }
    this.tellTransferListeners(changed);
  }

  /**
   * How much of the large value in `column` of row `rowId` (16 bytes) this
   * device holds (in its scope's persistent store); `null` for a value held inline, or from an older
   * native build.
   */
  downloadProgress(table: string, rowId: Uint8Array, column: string): TransferProgress | null {
    const json = this.transferAnswer(
      { type: "downloadProgress", table, rowId, column },
      "progress",
    );
    return json === undefined ? null : (JSON.parse(json) as TransferProgress | null);
  }

  /**
   * Keep `columns` of the rows `query` matches on this device, fetched whole
   * and kept current. The keep lives in the scope's persistent store, so it
   * outlives this foreground. Returns its id, the same for an equal keep.
   */
  keepOfflineQuery(query: Uint8Array, columns: string[]): number {
    const response = this.keepAnswer({ type: "keepOffline", query, columns });
    if (response.type !== "keptOffline") throw keepOfflineUnsupported();
    return response.id;
  }

  /** Stop keeping a keep current; what it fetched stays on the device. */
  releaseOffline(id: number): void {
    const response = this.keepAnswer({ type: "releaseOffline", id });
    if (response.type !== "releasedOffline") throw keepOfflineUnsupported();
  }

  /** How much of what a keep covers this device holds; `null` for an unknown keep. */
  keptProgress(id: number): TransferProgress | null {
    const response = this.keepAnswer({ type: "keptProgress", id });
    if (response.type !== "progress") throw keepOfflineUnsupported();
    return JSON.parse(response.progressJson) as TransferProgress | null;
  }

  /** A keep-offline command's answer; an older native build cannot keep. */
  private keepAnswer(command: ForegroundCommand): ForegroundResponse {
    let response: ForegroundResponse;
    try {
      response = this.execute(command);
    } catch (error) {
      if (rejectsCommand(error) || isUnencodedCommand(error)) throw keepOfflineUnsupported();
      throw error;
    }
    if (response.type === "operationError") throw foregroundOperationError(response);
    return response;
  }

  /**
   * Ids of `table`'s rows with a write the server has neither accepted nor
   * refused yet: this foreground's and the ones its scope's store recovered
   * after a restart. `null` from an older native build without the command:
   * it cannot tell, which is not "none pending".
   */
  pendingUploadRows(table: string): string[] | null {
    if (this.closed || this.pendingUploadRowsUnsupported) return null;
    let response: ForegroundResponse;
    try {
      response = this.execute({ type: "pendingUploadRows", table });
    } catch (error) {
      if (rejectsCommand(error)) {
        this.pendingUploadRowsUnsupported = true;
        return null;
      }
      throw error;
    }
    // A core error (an unknown table) is this call's, not a missing command:
    // it must not turn the report off for the rest of the session.
    if (response.type === "operationError") throw foregroundOperationError(response);
    if (response.type !== "pendingUploadRows") {
      this.pendingUploadRowsUnsupported = true;
      return null;
    }
    return response.rows.map(formatUuid);
  }

  /**
   * Delete this foreground's scope store: the native relay closes every
   * foreground of the scope (this one too) and its relay, then deletes the
   * store's files, keeping the account. Returns how many writes the server
   * had not confirmed it dropped.
   */
  deleteNativeStore(): { pendingUploads: number } {
    if (this.closed) throw runtimeClosedError("React Native native foreground runtime is closed");
    const response = this.execute({ type: "deleteStore" });
    if (response.type !== "storeDeleted") return unexpected("deleteStore", response.type);
    this.phase = "storeDeleted";
    return { pendingUploads: response.pendingUploads };
  }

  /**
   * How many of this foreground's commits still wait for the server's
   * verdict. An older native build without the command reports none.
   */
  pendingUploadCount(): number {
    if (this.pendingUploadCountUnsupported || this.closed) return 0;
    let response: ForegroundResponse;
    try {
      response = this.execute({ type: "pendingUploadCount" });
    } catch (error) {
      // An older host rejects the unknown command (InvalidCommand). A busy
      // host or a revoked handle is transient and must not disable the count.
      if (rejectsCommand(error)) this.pendingUploadCountUnsupported = true;
      return 0;
    }
    if (response.type !== "pendingUploadCount") {
      this.pendingUploadCountUnsupported = true;
      return 0;
    }
    return response.count;
  }

  /** Report query runs of at least `ms` milliseconds; 0 turns the log off. */
  setSlowQueryThresholdMs(ms: number): void {
    if (this.slowQueryLogUnsupported || this.closed) return;
    let response: ForegroundResponse;
    try {
      response = this.execute({ type: "setSlowQueryThresholdMs", ms: Math.round(ms) });
    } catch {
      this.slowQueryLogUnsupported = true;
      return;
    }
    if (response.type !== "slowQueryThresholdSet") this.slowQueryLogUnsupported = true;
  }

  isNativeForegroundClosed(): boolean {
    // Only a typed native closed/revoked receipt suppresses a stale wake.
    // Missing support or any unexpected native/probe failure is not closure.
    return this.closed || this.runtime.isClosed?.() === true;
  }

  openEncryption(): Promise<void> {
    return (this.encryptionOpening ??= new Promise((resolve, reject) => {
      this.advanceEncryptionOpen = () => {
        try {
          const response = this.execute({ type: "encryptionOpen" });
          if (response.type === "operationError") throw foregroundOperationError(response);
          if (response.type !== "encryptionOpen")
            return unexpected("encryptionOpen", response.type);
          if (!response.ready) return;
          this.advanceEncryptionOpen = undefined;
          resolve();
        } catch (error) {
          this.advanceEncryptionOpen = undefined;
          reject(error);
        }
      };
      this.advanceEncryptionOpen();
    }));
  }

  takeStoreRequests(): string[] {
    if (this.closed || this.runtime.isClosed?.()) {
      this.advanceEncryptionOpen?.();
      return [];
    }
    const response = this.execute({ type: "takeStoreRequests" });
    if (response.type === "operationError") throw foregroundOperationError(response);
    if (response.type !== "storeRequests") return unexpected("takeStoreRequests", response.type);
    return response.requests;
  }

  replyStore(id: string, ok: boolean, payload: string): boolean {
    if (this.closed || this.runtime.isClosed?.()) {
      this.advanceEncryptionOpen?.();
      return false;
    }
    const response = this.execute({ type: "replyStore", id, ok, payload });
    if (response.type === "operationError") throw foregroundOperationError(response);
    if (response.type !== "storeReply") return unexpected("replyStore", response.type);
    if (response.accepted) this.advanceEncryptionOpen?.();
    return response.accepted;
  }

  async encryptionCall(op: string, args?: Record<string, unknown> | null): Promise<string> {
    // The relay drives readiness even while its owner is busy. Polling that
    // operation must leave JS free to answer private store requests.
    const response = await this.completeOperation(
      this.encryptionCommand(op, args),
      op === "ready" ? "pollOnly" : "sharedTick",
    );
    return this.encryptionResult(op, response);
  }

  encryptionState(): string {
    return this.encryptionResult("state", this.encryptionCommand("state"));
  }

  tableIdentity(table: string): string {
    const result = this.encryptionCommand("spaceRow", {
      table,
      id: "00000000-0000-0000-0000-000000000000",
    });
    return (JSON.parse(this.encryptionResult("spaceRow", result)) as { scopeId: string }).scopeId;
  }

  encryptionSpaces(): string {
    return this.encryptionResult("spaces", this.encryptionCommand("spaces"));
  }

  encryptionUseSpace(table: string, id: string, open: boolean): void {
    this.encryptionResult("useSpace", this.encryptionCommand("useSpace", { table, id, open }));
  }

  encryptionSetOnline(online: boolean): void {
    this.encryptionResult("setOnline", this.encryptionCommand("setOnline", { online }));
  }

  takeEncryptionReports(): string[] {
    if (this.closed || this.runtime.isClosed?.()) return [];
    const response = this.execute({ type: "takeEncryptionReports" });
    if (response.type === "operationError") throw foregroundOperationError(response);
    if (response.type !== "encryptionReports") {
      return unexpected("takeEncryptionReports", response.type);
    }
    return response.reports;
  }

  private encryptionCommand(op: string, args?: Record<string, unknown> | null): ForegroundResponse {
    return this.execute({ type: "encryptionCall", op, argsJson: JSON.stringify(args ?? {}) });
  }

  private encryptionResult(op: string, response: ForegroundResponse): string {
    if (response.type === "operationError") throw foregroundOperationError(response);
    if (response.type !== "encryptionResult") return unexpected(op, response.type);
    return response.json;
  }

  nativeSessionMetadata(): {
    node: Uint8Array;
    registryAuthority: string;
    accountId: string | null;
    issuer: string;
    userId: string;
  } {
    const response = this.execute({ type: "nativeSessionMetadata" });
    if (response.type !== "nativeSessionMetadata")
      return unexpected("nativeSessionMetadata", response.type);
    return response;
  }

  disconnectNativeUpstream(): void {
    const response = this.execute({ type: "disconnectNativeUpstream" });
    if (response.type !== "nativeConnectionStatus")
      return unexpected("disconnectNativeUpstream", response.type);
  }

  reconnectNativeUpstream(): void {
    const response = this.execute({ type: "reconnectNativeUpstream" });
    if (response.type !== "nativeConnectionStatus")
      return unexpected("reconnectNativeUpstream", response.type);
  }

  nativeConnectionStatus(): NativeConnectionStatus {
    const response = this.execute({ type: "nativeConnectionStatus" });
    if (response.type !== "nativeConnectionStatus")
      return unexpected("nativeConnectionStatus", response.type);
    return response;
  }

  rejectAuthUpdate(): never {
    throw new Error(
      "React Native native foreground cannot rotate authentication in place; keep the existing admitted session or revoke the old native capability and create a new Db for the newly admitted session",
    );
  }

  drain(subscription: number, operation?: number): unknown[] | { pendingOperation: number } {
    const response =
      operation === undefined
        ? this.execute({ type: "drainSubscription", subscription })
        : this.execute({ type: "poll", operation });
    if (response.type === "pending") return { pendingOperation: response.operation };
    if (response.type === "operationError") {
      throw foregroundOperationError({
        ...response,
        reason: `React Native native foreground subscription failed: ${response.reason}`,
      });
    }
    if (response.type !== "subscriptionEvents")
      return unexpected("drainSubscription", response.type);
    return response.events.map((event) => {
      if (event.type === "delta") return event;
      if (event.type === "closed") return event;
      return {
        type: "rejected",
        reason: { type: "ServerFailure", code: event.reason },
      };
    });
  }

  unsubscribe(subscription: number): boolean {
    if (this.closed) return false;
    const response = this.execute({ type: "unsubscribe", subscription });
    if (response.type !== "unsubscribed") return unexpected("unsubscribe", response.type);
    // Native unsubscribe retires the stream handle synchronously but queues
    // its core cleanup for the following ordinary turn. Drive that turn here:
    // after the JS reader stops polling there may be no unrelated operation
    // to do it for us.
    if (response.closed) this.tickSince(this.tickFailures);
    return response.closed;
  }

  requestInsertPermissionAdvice(table: string, cells: Uint8Array) {
    return this.requestPermissionAdvice({ type: "insert", table, cells });
  }

  requestReadPermissionAdvice(table: string, rowId: Uint8Array) {
    return this.requestPermissionAdvice({ type: "read", table, rowId });
  }

  requestUpdatePermissionAdvice(table: string, rowId: Uint8Array, patch: Uint8Array) {
    return this.requestPermissionAdvice({ type: "update", table, rowId, patch });
  }

  requestDeletePermissionAdvice(table: string, rowId: Uint8Array) {
    return this.requestPermissionAdvice({ type: "delete", table, rowId });
  }

  private requestPermissionAdvice(action: Relay.NativeForegroundPermissionAdviceAction) {
    const since = this.tickFailures;
    let response = this.execute({ type: "permissionAdvice", action });
    if (response.type === "permissionAdvice") return response.advice;
    if (response.type === "operationError") throw foregroundOperationError(response);
    if (response.type !== "pending") return unexpected("permissionAdvice", response.type);
    const operation = response.operation;
    let completed = false;
    return {
      poll: (): string | null => {
        if (completed || this.closed) return "unknown";
        this.tickSince(since);
        response = this.execute({ type: "poll", operation });
        if (response.type === "pending") return null;
        completed = true;
        if (response.type === "operationError") throw foregroundOperationError(response);
        if (response.type !== "permissionAdvice")
          return unexpected("permissionAdvice", response.type);
        return response.advice;
      },
      cancel: (): boolean => {
        if (completed || this.closed) return false;
        completed = true;
        const cancelled = this.execute({ type: "cancel", operation });
        if (cancelled.type !== "cancelled")
          return unexpected("permissionAdvice cancellation", cancelled.type);
        return cancelled.cancelled;
      },
    };
  }

  /**
   * Resolve once every local write so far reached `tier`. A wait that does
   * not settle at once is a pollable read, so a caller that stops waiting
   * cancels it.
   */
  waitForPendingWrites(
    tier: string,
  ): Uint8Array | { poll(): Uint8Array | null; cancel(): boolean } {
    const since = this.tickFailures;
    let response = this.execute({ type: "waitForPendingWrites", tier });
    const settle = (): Uint8Array => {
      if (response.type === "operationError") throw foregroundOperationError(response);
      if (response.type !== "rows" || response.rows.length !== 0)
        return unexpected("waitForPendingWrites", response.type);
      return response.rows;
    };
    if (response.type !== "pending") return settle();
    const operation = response.operation;
    let completed = false;
    return {
      poll: (): Uint8Array | null => {
        if (completed || this.closed) throw new Error("waitForPendingWrites was cancelled");
        this.tickSince(since);
        response = this.execute({ type: "poll", operation });
        if (response.type === "pending") return null;
        completed = true;
        return settle();
      },
      cancel: (): boolean => {
        if (completed || this.closed) return false;
        completed = true;
        const cancelled = this.execute({ type: "cancel", operation });
        if (cancelled.type !== "cancelled")
          return unexpected("waitForPendingWrites cancellation", cancelled.type);
        return cancelled.cancelled;
      },
    };
  }

  async waitForTransaction(txId: Uint8Array, tier: string, observeOnly = false): Promise<void> {
    if (!["local", "global"].includes(tier)) {
      throw new Error(`Unsupported write durability tier: ${tier}`);
    }
    const since = this.tickFailures;
    let response = this.execute({ type: "waitForTransaction", txId, tier, observeOnly });
    while (response.type === "pending") {
      const operation = response.operation;
      await new Promise<void>((resolve) => setTimeout(resolve, 0));
      this.tickSince(since);
      response = this.execute({ type: "poll", operation });
    }
    if (response.type === "operationError") throw foregroundOperationError(response);
    if (response.type !== "transactionSettled")
      return unexpected("waitForTransaction", response.type);
  }

  private execute(command: ForegroundCommand): ForegroundResponse {
    this.assertOpen();
    return this.executeAllowClosed(command);
  }

  private pendingRows(operation: number): PendingForegroundRows {
    // Admitted just now, by the caller's `execute`.
    const since = this.tickFailures;
    let completed = false;
    let unreadable: string | null = null;
    let answeredAt: number | null = null;
    return {
      unreadable: () => unreadable,
      answeredAt: () => answeredAt,
      poll: () => {
        if (completed) throw new Error("Native foreground read is already complete");
        this.tickSince(since);
        const response = this.execute({ type: "poll", operation });
        if (response.type === "pending") return null;
        completed = true;
        if (response.type === "operationError") {
          throw foregroundOperationError({
            ...response,
            reason: `React Native native foreground read failed: ${response.reason}`,
          });
        }
        if (response.type !== "rows") return unexpected("poll", response.type);
        unreadable = response.unreadable ?? null;
        answeredAt = response.answeredAt ?? null;
        return response.rows;
      },
      cancel: () => {
        if (completed || this.closed) return;
        completed = true;
        const response = this.execute({ type: "cancel", operation });
        if (response.type !== "cancelled") return unexpected("read cancellation", response.type);
      },
    };
  }

  private executeAllowClosed(command: ForegroundCommand): ForegroundResponse {
    return this.commands.decodeNativeForegroundResponse(
      this.runtime.execute(this.commands.encodeNativeForegroundCommand(command)),
    );
  }

  private assertOpen(): void {
    if (this.closed) throw runtimeClosedError("React Native native foreground runtime is closed");
  }

  // The admitted native host already owns and validates the schema. A schema
  // view therefore shares this foreground rather than opening a second store.
  registerSchema(): NativeForegroundDb {
    return this;
  }

  beginTransaction(openTransactionId: string, kind: "mergeable" | "serializable"): void {
    this.assertOpen();
    if (this.transactions.has(openTransactionId)) {
      throw new Error(
        `React Native native foreground transaction ${openTransactionId} is already open`,
      );
    }
    const response = this.execute({ type: "beginTransaction", kind });
    if (response.type !== "transactionOpened") return unexpected("beginTransaction", response.type);
    this.transactions.set(openTransactionId, {
      handle: response.transaction,
      kind,
      closed: false,
    });
  }

  commitTransaction(openTransactionId: string): NativeForegroundWrite {
    const transaction = this.openTransaction(openTransactionId, "commit");
    const response = this.execute({
      type: "commitTransaction",
      transaction: transaction.handle,
    });
    if (response.type === "operationError") throw foregroundOperationError(response);
    if (response.type !== "transactionCommitted")
      return unexpected("commitTransaction", response.type);
    this.transactions.delete(openTransactionId);
    transaction.closed = true;
    return nativeWrite(this, response.txId);
  }

  rollbackTransaction(openTransactionId: string): void {
    const transaction = this.openTransaction(openTransactionId, "rollback");
    const response = this.execute({
      type: "rollbackTransaction",
      transaction: transaction.handle,
    });
    if (response.type !== "transactionRolledBack")
      return unexpected("rollbackTransaction", response.type);
    this.transactions.delete(openTransactionId);
    transaction.closed = true;
  }

  insert(
    table: string,
    cells: Uint8Array,
    options?: ForegroundMutationOptions,
  ): NativeForegroundWrite {
    return this.directMutation("insert", table, options?.rowId, cells, options);
  }

  insertInTransaction(
    openTransactionId: string,
    table: string,
    cells: Uint8Array,
    options?: ForegroundMutationOptions,
  ): Uint8Array {
    return this.stageMutation(
      this.openTransaction(openTransactionId, "insert into"),
      "insert",
      table,
      options?.rowId,
      cells,
      options,
    );
  }

  update(
    table: string,
    rowId: Uint8Array,
    patch: Uint8Array,
    options?: ForegroundMutationOptions,
  ): NativeForegroundWrite {
    return this.directMutation("update", table, rowId, patch, options);
  }

  updateInTransaction(
    openTransactionId: string,
    table: string,
    rowId: Uint8Array,
    patch: Uint8Array,
    options?: ForegroundMutationOptions,
  ): void {
    this.stageMutation(
      this.openTransaction(openTransactionId, "update in"),
      "update",
      table,
      rowId,
      patch,
      options,
    );
  }

  upsert(
    table: string,
    rowId: Uint8Array,
    cells: Uint8Array,
    options?: ForegroundMutationOptions,
  ): NativeForegroundWrite {
    return this.directMutation("upsert", table, rowId, cells, options);
  }

  upsertInTransaction(
    openTransactionId: string,
    table: string,
    rowId: Uint8Array,
    cells: Uint8Array,
    options?: ForegroundMutationOptions,
  ): void {
    this.stageMutation(
      this.openTransaction(openTransactionId, "upsert into"),
      "upsert",
      table,
      rowId,
      cells,
      options,
    );
  }

  delete(
    table: string,
    rowId: Uint8Array,
    options?: ForegroundMutationOptions,
  ): NativeForegroundWrite {
    return this.directMutation("delete", table, rowId, new Uint8Array(), options);
  }

  deleteInTransaction(
    openTransactionId: string,
    table: string,
    rowId: Uint8Array,
    options?: ForegroundMutationOptions,
  ): void {
    this.stageMutation(
      this.openTransaction(openTransactionId, "delete from"),
      "delete",
      table,
      rowId,
      new Uint8Array(),
      options,
    );
  }

  restore(
    table: string,
    rowId: Uint8Array,
    cells: Uint8Array,
    options?: ForegroundMutationOptions,
  ): NativeForegroundWrite {
    return this.directMutation("restore", table, rowId, cells, options);
  }

  restoreInTransaction(
    openTransactionId: string,
    table: string,
    rowId: Uint8Array,
    cells: Uint8Array,
    options?: ForegroundMutationOptions,
  ): void {
    this.stageMutation(
      this.openTransaction(openTransactionId, "restore in"),
      "restore",
      table,
      rowId,
      cells,
      options,
    );
  }

  connectUpstream(): never {
    return unsupported("JavaScript upstream transport");
  }

  writeState(txId: Uint8Array): unknown {
    const response = this.execute({ type: "writeState", txId });
    if (response.type === "operationError") throw foregroundOperationError(response);
    if (response.type !== "writeState") return unexpected("writeState", response.type);
    return JSON.parse(response.stateJson);
  }

  updateLargeValues(
    table: string,
    rowId: Uint8Array,
    patch: Uint8Array,
    descriptors: readonly unknown[],
    updatedAtMs?: number,
  ): NativeForegroundWrite {
    const response = this.execute({
      type: "updateLargeValues",
      table,
      rowId,
      patch,
      descriptorsJson: JSON.stringify(descriptors),
      updatedAtMs,
    });
    if (response.type === "operationError") throw foregroundOperationError(response);
    if (response.type !== "transactionCommitted")
      return unexpected("updateLargeValues", response.type);
    return nativeWrite(this, response.txId, rowId);
  }

  /**
   * Partial-value updates through a branch view (`{ head?, base?,
   * updatedAtMs? }`). A native build from before the command refuses it, and
   * so does this call, explicitly, rather than writing the root.
   */
  updateLargeValuesWithOptions(
    table: string,
    rowId: Uint8Array,
    patch: Uint8Array,
    descriptors: readonly unknown[],
    options?: { head?: unknown; base?: unknown; updatedAtMs?: number },
  ): NativeForegroundWrite {
    let response: ForegroundResponse;
    try {
      response = this.execute({
        type: "updateLargeValuesWithOptions",
        table,
        rowId,
        patch,
        descriptorsJson: JSON.stringify(descriptors),
        optionsJson: JSON.stringify(options ?? {}),
      });
    } catch (error) {
      if (rejectsCommand(error) || isUnencodedCommand(error)) {
        throw new Error(
          "Partial-value updates (applyDiffs, editedFrom) in branch views are not supported by this native build yet; rebuild the native app with this Jazz version.",
        );
      }
      throw error;
    }
    if (response.type === "operationError") throw foregroundOperationError(response);
    if (response.type !== "transactionCommitted")
      return unexpected("updateLargeValuesWithOptions", response.type);
    return nativeWrite(this, response.txId, rowId);
  }

  beginStreamingMutation(
    table: string,
    rowId: Uint8Array,
    cells: Uint8Array,
    column: string,
    mutation: "insert" | "update" | "upsert" = "insert",
    _author?: Uint8Array,
    _attribution?: Uint8Array,
    updatedAtMs?: number,
    head?: unknown,
    base?: unknown,
    transaction?: string,
    addCreatorAsMember?: boolean,
  ) {
    if (updatedAtMs !== undefined && (!Number.isSafeInteger(updatedAtMs) || updatedAtMs < 0)) {
      throw new Error("updatedAtMs must be a non-negative safe integer");
    }
    const response = this.execute({
      type: "beginStreamingMutation",
      mutation,
      table,
      rowId,
      cells,
      column,
      optionsJson: JSON.stringify({ updatedAtMs, head, base, transaction, addCreatorAsMember }),
    });
    if (response.type === "operationError") throw foregroundOperationError(response);
    if (response.type !== "streamingMutationOpened")
      return unexpected("beginStreamingMutation", response.type);
    const upload = response.upload;
    let closed = false;
    const assertOpen = () => {
      if (closed) throw new Error("streaming mutation is closed");
      this.assertOpen();
    };
    return {
      push: async (chunk: Uint8Array): Promise<void> => {
        assertOpen();
        const pushed = await this.completeOperation(
          this.execute({ type: "pushStreamingMutation", upload, chunk }),
        );
        if (pushed.type === "operationError") throw foregroundOperationError(pushed);
        if (pushed.type !== "streamingMutationPushed")
          return unexpected("pushStreamingMutation", pushed.type);
      },
      finishInTransaction: async (): Promise<void> => {
        assertOpen();
        const finished = await this.completeOperation(
          this.execute({ type: "finishStreamingMutation", upload }),
        );
        closed = true;
        if (finished.type === "operationError") throw foregroundOperationError(finished);
        if (finished.type !== "mutationStaged")
          return unexpected("finishStreamingMutation", finished.type);
      },
      finish: async (): Promise<NativeForegroundWrite> => {
        assertOpen();
        const since = this.tickFailures;
        let finished = this.execute({ type: "finishStreamingMutation", upload });
        if (finished.type === "operationError") throw foregroundOperationError(finished);
        closed = true;
        while (finished.type === "pending") {
          const operation = finished.operation;
          await new Promise<void>((resolve) => setTimeout(resolve, 0));
          this.tickSince(since);
          finished = this.execute({ type: "poll", operation });
        }
        if (finished.type === "operationError") throw foregroundOperationError(finished);
        if (finished.type !== "transactionCommitted")
          return unexpected("finishStreamingMutation", finished.type);
        return nativeWrite(this, finished.txId, rowId);
      },
      abort: async (): Promise<boolean> => {
        if (closed || this.closed) return false;
        const admitted = this.execute({ type: "abortStreamingMutation", upload });
        if (admitted.type === "operationError") throw foregroundOperationError(admitted);
        closed = true;
        const aborted = await this.completeOperation(admitted);
        if (aborted.type === "operationError") throw foregroundOperationError(aborted);
        if (aborted.type !== "streamingMutationAborted")
          return unexpected("abortStreamingMutation", aborted.type);
        return aborted.aborted;
      },
    };
  }

  /**
   * Polls an admitted operation to its result. `drive` says how the wait
   * treats the core tick:
   * - `ownTick`: ticks, and a tick failure is the operation's (streaming
   *   mutations run through the core), so it cancels the operation; a held
   *   failure is its own only if it happened while the operation was
   *   pending (the response was admitted just before this call);
   * - `sharedTick`: ticks, but the relay runs the operation (encryption
   *   calls), so a tick failure is not its own. Cancelling would drop work
   *   that may not be repeatable (a spent approval). The operation keeps
   *   polling to its own result and the first failure is held for the next
   *   `tick()`, whose caller owns core failures;
   * - `pollOnly`: never ticks (readiness, which must not wait for the owner).
   * Only the operation's own poll failure, or closing, cancels it otherwise.
   */
  private async completeOperation(
    response: ForegroundResponse,
    drive: "ownTick" | "sharedTick" | "pollOnly" = "ownTick",
  ): Promise<ForegroundResponse> {
    const since = this.tickFailures;
    while (response.type === "pending") {
      const operation = response.operation;
      try {
        await new Promise<void>((resolve) => setTimeout(resolve, 0));
        if (drive === "ownTick") this.tickSince(since);
        if (drive === "sharedTick") this.tickAlongside();
        response = this.execute({ type: "poll", operation });
      } catch (error) {
        this.cancelInterruptedOperation(operation, drive !== "pollOnly");
        throw error;
      }
    }
    return response;
  }

  private tickAlongside(): void {
    this.assertOpen();
    try {
      this.driveTick();
    } catch (error) {
      this.heldTickFailure ??= { error, at: ++this.tickFailures };
    }
  }

  private cancelInterruptedOperation(operation: number, probe: boolean): void {
    if (this.closed) return;
    // A probe can ask the owner to drive. Readiness uses its nonblocking
    // cancel directly and lets the native handle check its own liveness.
    if (probe) {
      try {
        if (this.isNativeForegroundClosed()) return;
      } catch {
        // A failed probe leaves native cancellation to validate the handle.
      }
    }
    try {
      this.execute({ type: "cancel", operation });
    } catch {
      // Preserve the error that interrupted the wait.
    }
  }

  private directMutation(
    mutation: ForegroundMutationKind,
    table: string,
    rowId: Uint8Array | undefined,
    cells: Uint8Array,
    options?: ForegroundMutationOptions,
  ): NativeForegroundWrite {
    if (mutation === "upsert" && options && "branch" in options)
      throw new Error("upsert option `branch` is not supported; use `head`");
    if (
      options?.updatedAtMs !== undefined &&
      (!Number.isSafeInteger(options.updatedAtMs) || options.updatedAtMs < 0)
    )
      throw new Error("updatedAtMs must be a non-negative safe integer");
    const {
      rowId: _rowId,
      author: _author,
      attribution: _attribution,
      ...wireOptions
    } = options ?? {};
    const response = this.execute({
      type: "directMutation",
      mutation,
      table,
      rowId,
      cells,
      optionsJson: JSON.stringify(wireOptions),
    });
    if (response.type === "operationError") throw foregroundOperationError(response);
    if (response.type !== "mutationCommitted") return unexpected(mutation, response.type);
    return nativeWrite(this, response.txId, response.rowId);
  }

  private stageMutation(
    transaction: NativeForegroundTransaction,
    mutation: ForegroundMutationKind,
    table: string,
    rowId: Uint8Array | undefined,
    cells: Uint8Array,
    options?: ForegroundMutationOptions,
  ): Uint8Array {
    if (transaction.closed) throw new Error("React Native native foreground transaction is closed");
    if (mutation === "upsert" && options && "branch" in options) {
      throw new Error(
        "upsert option `branch` is not supported; use `head` (and optional `base`) for a branch view",
      );
    }
    if (
      options?.updatedAtMs !== undefined &&
      (!Number.isSafeInteger(options.updatedAtMs) || options.updatedAtMs < 0)
    ) {
      throw new Error("updatedAtMs must be a non-negative safe integer");
    }
    // Identity belongs to the admitted native capability, never the command.
    const {
      rowId: _rowId,
      author: _author,
      attribution: _attribution,
      ...wireOptions
    } = options ?? {};
    const response = this.execute({
      type: "stageMutation",
      transaction: transaction.handle,
      mutation,
      table,
      rowId,
      cells,
      optionsJson: JSON.stringify(wireOptions),
    });
    if (response.type === "operationError") throw foregroundOperationError(response);
    if (mutation === "insert" && response.type === "inserted") return response.rowId;
    if (mutation !== "insert" && response.type === "mutationStaged") return rowId!;
    return unexpected(mutation, response.type);
  }

  private openTransaction(id: string, operation: string): NativeForegroundTransaction {
    const transaction = this.transactions.get(id);
    if (!transaction || transaction.closed) {
      throw new Error(
        `React Native native foreground cannot ${operation} unknown transaction ${id}`,
      );
    }
    return transaction;
  }
}

type NativeForegroundTransaction = {
  handle: number;
  kind: "mergeable" | "serializable";
  closed: boolean;
};

type NativeForegroundWrite = {
  /** Public write identity. Native binding spellings are normalized here. */
  readonly txId: string;
  readonly payload: Uint8Array;
  readonly rowId: Uint8Array;
  wait(tier: string, observeOnly?: boolean): Promise<void>;
  writeState(): unknown;
  /** How far its upload of large values has got; `null` without them. */
  progress(): TransferProgress | null;
  close(): boolean;
};

function nativeWrite(
  db: NativeForegroundDb,
  txId: Uint8Array<ArrayBufferLike>,
  rowId: Uint8Array<ArrayBufferLike> = new Uint8Array(16),
): NativeForegroundWrite {
  const id = formatTransactionId(txId);
  let closed = false;
  return {
    txId: id,
    payload: new Uint8Array(),
    rowId: rowId.slice(),
    async wait(tier: string, observeOnly = false): Promise<void> {
      if (closed) throw new Error("write state is unavailable");
      await db.waitForTransaction(txId, tier, observeOnly);
    },
    writeState: () => {
      if (closed) throw new Error("write state is unavailable");
      return db.writeState(txId);
    },
    progress: () => db.transferProgress(id),
    close: () => {
      if (closed) return false;
      closed = true;
      return true;
    },
  };
}

class NativeForegroundSubscription {
  private closed = false;
  private pendingOperation: number | undefined;

  constructor(
    private readonly handle: number,
    private readonly db: NativeForegroundDb,
  ) {}

  readAll(): unknown[] | { retryAfterMs(): number } {
    if (this.closed) return [];
    // Native core publication already materializes the canonical event before
    // waking this owner. Keep this pull delivery-only: a foreground read must
    // never run a full relay tick while the JS mutation call is returning.
    const events = this.db.drain(this.handle, this.pendingOperation);
    if (!Array.isArray(events)) {
      this.pendingOperation = events.pendingOperation;
      return { retryAfterMs: () => 0 };
    }
    this.pendingOperation = undefined;
    // An empty batch is a ready native pull with no current event. Returning
    // it lets NativeRuntimeAdapter finish the reader so the next native wake
    // can restart it; a timer here recreates the old relay-polling latency.
    return events;
  }

  close(): boolean {
    if (this.closed) return false;
    this.closed = true;
    return this.db.unsubscribe(this.handle);
  }
}

/**
 * The error a failed foreground operation throws: the unchanged reason text as
 * the message, plus the stable core `code` when a core error caused it.
 */
function foregroundOperationError(response: {
  reason: string;
  code?: string;
  reasonName?: string;
  space?: { scopeId: string; identifier: string };
}): Error {
  const error = new Error(response.reason);
  if (response.code !== undefined) Object.assign(error, { code: response.code });
  if (response.reasonName !== undefined) Object.assign(error, { reason: response.reasonName });
  if (response.space !== undefined) Object.assign(error, { space: response.space });
  return error;
}

function unsupported(operation: string): never {
  throw new Error(`${REACT_NATIVE_UNSUPPORTED_ERROR}; ${operation} is unavailable`);
}

function unexpected(operation: string, response: string): never {
  throw new Error(
    `React Native native foreground ${operation} returned unexpected ${response} response`,
  );
}

function formatTransactionId(bytes: Uint8Array<ArrayBufferLike>): string {
  if (bytes.byteLength !== 16)
    throw new Error("React Native native foreground returned malformed transaction id");
  const hex = Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("");
  return hex;
}

/** A `jazz-rn` command codec from before a command cannot encode it. */
function keepOfflineUnsupported(): Error {
  return new Error("this native build cannot keep values offline");
}

function isUnencodedCommand(error: unknown): boolean {
  return error instanceof Error && error.message === "Unsupported native foreground command";
}

/**
 * Whether the native host refused a command it does not know. A native build
 * sets the relay status as `error.code` (`invalid_command` for an unknown
 * command); a lifecycle or encode failure is not a missing command. A build
 * older than the code threw the same text for every failure, so without a
 * code only that text says so.
 */
function rejectsCommand(error: unknown): boolean {
  const code =
    typeof error === "object" && error !== null ? (error as { code?: unknown }).code : undefined;
  if (typeof code === "string") return code === "invalid_command";
  const message = error instanceof Error ? error.message : String(error);
  return message.includes("runtime failed during execute");
}

/**
 * A foreground read still to finish (or finished with rows left out). Once it
 * is done, `unreadable` names the rows it left out because they could not be
 * decrypted, as JSON; `null` when none.
 */
type PendingForegroundRows = {
  poll(): Uint8Array | null;
  cancel(): void;
  unreadable(): string | null;
  /** The position a read of the past was answered at; null for a read of the present. */
  answeredAt(): number | null;
};

interface WatchedDownload {
  table: string;
  rowId: Uint8Array;
  id: string;
  column: string;
  watchers: number;
  progress: TransferProgress;
  countedAt: number;
}

function downloadTransfer(watched: WatchedDownload): Transfer {
  return {
    direction: "download",
    table: watched.table,
    id: watched.id,
    column: watched.column,
    ...watched.progress,
  };
}

/** The native transfers; builds before downloads were reported leave `direction` out. */
function parseTransfers(json: string): Transfer[] {
  return (JSON.parse(json) as object[]).map(
    (transfer) => ({ direction: "upload", ...transfer }) as Transfer,
  );
}
