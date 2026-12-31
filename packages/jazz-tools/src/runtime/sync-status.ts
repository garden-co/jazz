import type { AuthFailureReason } from "./auth-state.js";

/** Why a {@link LinkStatus} is `offline`. */
export type OfflineReason =
  | "disconnected"
  | "network"
  | "auth"
  | "stopped"
  | "update-required"
  | "authority-changed"
  | "held-by-another-tab";

/**
 * The upstream connection as an app should show it.
 *
 * - `local-only`: no server is configured; nothing is ever uploaded.
 * - `connecting`: the first connection attempt, or a reconnect after a short
 *   drop that has not been reported as an outage yet.
 * - `connected`: the server admitted this client.
 * - `offline`: not connected, with the reason:
 *   - `disconnected`: the app called `db.disconnect()`.
 *   - `network`: the server has been unreachable for a while; the client
 *     keeps retrying (`retrying: true`).
 *   - `auth`: the server refused the credential. The client waits for a new
 *     one (`db.updateAuthToken(...)`, or a fresh sign-in through the app's
 *     backend). `authReason` says why, once known (`"revoked"` after
 *     `jazz.revokeUser`).
 *   - `update-required`: update the app before syncing again. A persistent store keeps its data.
 *   - `stopped`: a failure retrying cannot fix (a protocol error or an
 *     incompatible server); only `db.reconnect()` tries again.
 *   - `authority-changed`: the server serves another history than this
 *     client's local store (its store was recreated, or it is another app's
 *     server), so nothing syncs with it. Waits for the server fail with an
 *     `AuthorityChangedError`, which says how to recover: reset the local
 *     store (`db.deleteClientStorage()` in the browser). Nothing is reset
 *     automatically, so unsynced writes are never discarded behind the
 *     app's back.
 *   - `held-by-another-tab` (browser): another tab holds this account's
 *     local store, under another sign-in (it was still the guest when this
 *     tab signed up) or with another build's schema (it still runs the
 *     app's previous deploy), and has not let go for a while. The tab keeps trying
 *     (`retrying: true`) and joins once the other tab follows or closes;
 *     waits fail meanwhile with a `StoreHeldByAnotherTabError`.
 */
export type LinkStatus =
  | { state: "local-only" }
  | { state: "connecting" }
  | { state: "connected" }
  | {
      state: "offline";
      reason: OfflineReason;
      retrying: boolean;
      /**
       * With `reason: "auth"`, why the server refused the credential, once
       * the client knows. `"revoked"`: the backend ended this user's
       * sessions (`jazz.revokeUser`) or the account identity was retired.
       * Writes made meanwhile stay pending: they upload if the session signs
       * in as the same user again, and are dropped (or, with
       * `clearOnSignOut`, wiped) when it signs out. An app can stop taking
       * edits from here on.
       */
      authReason?: AuthFailureReason;
    };

/** Whether this client's data has reached the server, as `db.getSyncStatus()` reports it. */
export interface SyncStatus {
  /** The upstream connection. */
  link: LinkStatus;
  /**
   * Transactions this client committed that the server has neither accepted
   * nor rejected yet. In Node and React Native this includes ones recovered
   * from local storage after a restart; a browser tab counts only its own
   * commits, since the shared worker uploads recovered ones. Rejections are
   * reported through `db.onMutationError`.
   */
  pendingUploads: number;
  /**
   * When the oldest of {@link pendingUploads} was committed, in Unix ms, or
   * null when none waits. How long a write has been stuck is
   * `Date.now() - oldestPendingAt`.
   */
  oldestPendingAt: number | null;
  /**
   * This client's transactions the server rejected since the Db opened.
   * Each is also reported through `db.onMutationError`, or to the write
   * whose `wait()` claimed it.
   */
  rejected: number;
  /**
   * The latest thing that went wrong with sync since the Db opened, and
   * when: a rejected transaction, or the link failing. It stays after the
   * link recovers (`link` says how things are now), so an agent or a
   * debugging person can see what happened and when.
   */
  lastError: SyncError | null;
  /**
   * Nothing waits for upload and the link is connected, or no server is
   * configured.
   */
  synced: boolean;
}

/** What went wrong, as {@link SyncStatus.lastError} reports it. */
export type SyncError =
  | {
      /** The server rejected a transaction this client committed. */
      kind: "rejected";
      /** The public error code, such as `permission_denied`. */
      code: string;
      message: string;
      /** When the rejection arrived, in Unix ms. */
      at: number;
    }
  | LinkFailure;

/** The link failing, as {@link SyncError} reports it. */
export interface LinkFailure {
  /** Why, as an offline {@link LinkStatus} names it. */
  kind: Exclude<OfflineReason, "disconnected">;
  message: string;
  /** When the link failed this way, in Unix ms. */
  at: number;
}

/** @internal A client's uploads, as the core reports them. */
export interface UploadStatus {
  pending: number;
  oldestPendingAt: number | null;
  rejected: number;
  lastRejection: { code: string; message: string; at: number } | null;
  /**
   * Changes whenever a write joins or leaves the pending set, also when the
   * count and the oldest time stay as they were; 0 from a host that does
   * not report it.
   */
  pendingRevision: number;
}

/**
 * How far a transfer of large values (a file, a long text) has got: bytes
 * and a coarse state, nothing finer (SPEC 19.12).
 *
 * - `staging`: committed here; its upload has not started on this link yet.
 * - `waiting`: offline, or waiting to try again.
 * - `transferring`: going up, or waiting for the server's verdict.
 * - `done`: the write was accepted with its values (a download: all held).
 * - `failed`: the write was refused.
 *
 * For an upload, `totalBytes` is the values' length and `doneBytes` counts
 * what the server stored of it (through any worker or relay on the way).
 * For a download, `doneBytes` counts what this device holds.
 */
export interface TransferProgress {
  totalBytes: number;
  doneBytes: number;
  state: "staging" | "waiting" | "transferring" | "done" | "failed";
}

/** One write's upload, as `db.transfers` lists it. */
export interface UploadTransfer extends TransferProgress {
  direction: "upload";
  /** The write's transaction id, as its handle's `txId` resolves to. */
  txId: string;
}

/**
 * The download of one large value someone follows with
 * `db.onDownloadProgress`, as `db.transfers` lists it. `doneBytes` counts
 * what this device holds of the value.
 */
export interface DownloadTransfer extends TransferProgress {
  direction: "download";
  table: string;
  /** The row's id. */
  id: string;
  column: string;
}

/** An upload, or a followed download, as `db.transfers` lists it. */
export type Transfer = UploadTransfer | DownloadTransfer;

/** @internal The upload status of a client that has uploaded nothing. */
export const NO_UPLOADS: UploadStatus = Object.freeze({
  pending: 0,
  oldestPendingAt: null,
  rejected: 0,
  lastRejection: null,
  pendingRevision: 0,
});

/** @internal The upload status from a count alone (a host without the full status). */
export function uploadStatusFromCount(pending: number): UploadStatus {
  return { ...NO_UPLOADS, pending };
}

/** @internal Whether two pending-row answers name the same rows (both sorted). */
export function samePendingUploadRows(
  a: readonly string[] | null,
  b: readonly string[] | null,
): boolean {
  if (a === b) return true;
  if (a === null || b === null || a.length !== b.length) return false;
  return a.every((id, index) => id === b[index]);
}

/** @internal The later of a rejection and a link failure. */
export function latestSyncError(uploads: UploadStatus, link: LinkFailure | null): SyncError | null {
  const rejection = uploads.lastRejection
    ? ({ kind: "rejected", ...uploads.lastRejection } as const)
    : null;
  if (!rejection) return link;
  if (!link) return rejection;
  return link.at > rejection.at ? link : rejection;
}

/** @internal The failure an offline link reports, or null for a link that is not failing. */
export function linkFailureOf(link: LinkStatus, message: string | undefined): LinkFailure | null {
  if (link.state !== "offline" || link.reason === "disconnected") return null;
  const said = {
    network: "The server is unreachable; retrying.",
    auth: "The server refused this client's credential.",
    "update-required": "Update the app to resume syncing.",
    stopped: "The link stopped for good; only db.reconnect() tries again.",
    "authority-changed": "The server serves another history than this client's local store.",
    "held-by-another-tab":
      "Another tab holds this account's local store, under another sign-in or with another build of the app.",
  }[link.reason];
  return { kind: link.reason, message: message || said, at: Date.now() };
}

function sameSyncError(a: SyncError | null, b: SyncError | null): boolean {
  if (a === b) return true;
  if (!a || !b) return false;
  return (
    a.kind === b.kind &&
    a.at === b.at &&
    a.message === b.message &&
    (a.kind !== "rejected" || (b.kind === "rejected" && a.code === b.code))
  );
}

/** @internal The upstream link machine's status, as the core reports it to its host. */
export interface UpstreamLinkStatus {
  phase:
    | "noServer"
    | "offline"
    | "connecting"
    | "live"
    | "backoff"
    | "awaitingCredential"
    | "stopped";
  reason?: string | null;
  outagePublished: boolean;
}

/** The server uses an existing unsupported_feature error so older clients
 * also stop. Some transports prefix the message with the wire error code. */
export function stoppedLink(message?: string | null): LinkStatus {
  return offlineLink(
    /^(unsupported_feature: )?update_required:/.test(message ?? "") ? "update-required" : "stopped",
  );
}

export const LOCAL_ONLY: LinkStatus = Object.freeze({ state: "local-only" });
export const CONNECTING: LinkStatus = Object.freeze({ state: "connecting" });
export const CONNECTED: LinkStatus = Object.freeze({ state: "connected" });

/** @internal The app-facing status of an offline link. */
export function offlineLink(reason: OfflineReason, retrying = reason === "network"): LinkStatus {
  return { state: "offline", reason, retrying };
}

/**
 * @internal Map the core link machine's status to {@link LinkStatus}. A
 * dropped link that is retrying reads as `connecting` until the machine
 * publishes an outage, so a short blip never shows as offline.
 */
export function linkStatusFromUpstream(status: UpstreamLinkStatus | null): LinkStatus {
  switch (status?.phase ?? "noServer") {
    case "noServer":
      return LOCAL_ONLY;
    case "offline":
      return offlineLink("disconnected");
    case "live":
      return CONNECTED;
    case "connecting":
    case "backoff":
      return status!.outagePublished ? offlineLink("network") : CONNECTING;
    case "awaitingCredential":
      return offlineLink("auth");
    case "stopped":
      return stoppedLink(status?.reason);
  }
}

export function sameLinkStatus(a: LinkStatus, b: LinkStatus): boolean {
  if (a.state !== b.state) return false;
  if (a.state !== "offline" || b.state !== "offline") return true;
  return a.reason === b.reason && a.retrying === b.retrying && a.authReason === b.authReason;
}

/** @internal Assemble a {@link SyncStatus}. */
export function syncStatus(
  link: LinkStatus,
  uploads: UploadStatus = NO_UPLOADS,
  linkFailure: LinkFailure | null = null,
): SyncStatus {
  return {
    link,
    pendingUploads: uploads.pending,
    oldestPendingAt: uploads.pending === 0 ? null : uploads.oldestPendingAt,
    rejected: uploads.rejected,
    lastError: latestSyncError(uploads, linkFailure),
    synced: uploads.pending === 0 && (link.state === "connected" || link.state === "local-only"),
  };
}

export function sameSyncStatus(a: SyncStatus, b: SyncStatus): boolean {
  return (
    a.pendingUploads === b.pendingUploads &&
    a.oldestPendingAt === b.oldestPendingAt &&
    a.rejected === b.rejected &&
    sameSyncError(a.lastError, b.lastError) &&
    sameLinkStatus(a.link, b.link)
  );
}

/** @internal Whether two upload statuses report the same. */
export function sameUploadStatus(a: UploadStatus, b: UploadStatus): boolean {
  return (
    a.pending === b.pending &&
    a.oldestPendingAt === b.oldestPendingAt &&
    a.rejected === b.rejected &&
    (a.pendingRevision ?? 0) === (b.pendingRevision ?? 0) &&
    a.lastRejection?.at === b.lastRejection?.at &&
    a.lastRejection?.code === b.lastRejection?.code
  );
}

/**
 * @internal Listener set that publishes a derived value only when it changed.
 * Publication is deferred to a microtask so that intermediate values inside
 * one synchronous transition are never observed.
 */
export class DerivedStatePublisher<T> {
  private readonly listeners = new Set<(value: T) => void>();
  private published: T | undefined;
  private scheduled = false;

  constructor(
    private readonly read: () => T,
    private readonly same: (a: T, b: T) => boolean = Object.is,
  ) {}

  subscribe(listener: (value: T) => void, signal: AbortSignal): void {
    if (signal.aborted) return;
    // Changes are not tracked while nobody listens; resynchronize first.
    if (this.listeners.size === 0) this.published = this.read();
    this.listeners.add(listener);
    signal.addEventListener("abort", () => this.listeners.delete(listener), {
      once: true,
    });
  }

  get hasListeners(): boolean {
    return this.listeners.size > 0;
  }

  /** Schedule a comparison against the last published value. */
  changed(): void {
    if (this.scheduled || this.listeners.size === 0) return;
    this.scheduled = true;
    queueMicrotask(() => {
      this.scheduled = false;
      const value = this.read();
      if (this.published !== undefined && this.same(value, this.published)) return;
      this.published = value;
      for (const listener of [...this.listeners]) listener(value);
    });
  }
}
