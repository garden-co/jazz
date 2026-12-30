import { textAnchorsFrom, type TextAnchors } from "../runtime/text-anchors.js";
import type { WebSocketConstructor } from "../runtime/native-runtime/websocket.js";
import { clientScope } from "../runtime/client-scope.js";
import type { Encryption } from "../encryption/index.js";
import { declaresEncryption, keylessBackend, keylessEncryption } from "../encryption/node-host.js";
import { declaredEntries } from "../encryption/plain-schema.js";
import { isWhitespaceOnlySecret, WHITESPACE_BACKEND_SECRET } from "../accounts/registry-client.js";
import { backendNative } from "./backend-native.js";
import type { WasmSchema } from "../drivers/types.js";
import { serializeRuntimeSchema } from "../drivers/schema-wire.js";
import type { CompiledPermissionsMap as CompiledPermissions } from "../schema-permissions.js";
import {
  DEFAULT_CLIENT_FIRST_LOAD_REMOTE_WAIT_MS,
  JazzClient,
  PersistedWriteRejectedError,
  type EarlierWrites,
  type ExplainedRows,
  type MutationErrorEvent,
  type MutationErrorListenerOptions,
  type PermissionAdvice,
  type Runtime,
  type TransactionAdmission,
  type TransactionKind,
  type TxId,
} from "../runtime/client.js";
import type { AppContext, Session } from "../runtime/context.js";
import type { QueryBuilder, QueryOptions, TableProxy, Transaction } from "../runtime/db.js";
import { NO_UPLOADS, type UploadStatus } from "../runtime/sync-status.js";
import { RuntimeSource, type RuntimeClientContext } from "../runtime/runtime-source.js";
import {
  Db,
  loadRow,
  type DbConfig,
  type DbDeltaSubscriptionCallbacks,
  type InternalDbQueryOptions,
  type SubscriptionHandle,
} from "../runtime/db.js";
import { NativeRuntimeAdapter } from "../runtime/native-runtime/native-runtime-adapter.js";
import { randomNodeUuidBytes } from "../runtime/runtime-entropy.js";
import { shippedMigrations, type ClientMigrations } from "../runtime/client-migrations.js";
import { DbAccessContext } from "../runtime/db-access-context.js";
import { canonicalAuthorSubject, withCanonicalUser } from "../runtime/author-id.js";
import { authorBytesForSession } from "../runtime/author-id.js";
import type { AuthState } from "../runtime/auth-state.js";
import { mergePermissionsIntoWasmSchema } from "../schema-permissions.js";
import {
  resolveSchemaSource,
  type QuerySchemaSource,
  type SchemaSourceInput,
  type WasmSchemaSource,
} from "../schema-source.js";
import { verifiedLocalFirstRequestProof } from "./request-auth.js";
import { establishedAt, proofExpiry } from "./session-times.js";
import { startTimer } from "./session-expiry.js";
import {
  resolveUserConnectionOptions,
  UserConnections,
  type UserConnection,
  type UserConnectionOptions,
} from "./user-connections.js";
import { LOCAL_FIRST_JWT_ISSUER } from "../runtime/client-session.js";
import { deterministicBytes } from "../runtime/deterministic-bytes.js";

export type BackendSchemaSource = WasmSchemaSource;
export type BackendQuerySchemaSource = QuerySchemaSource;
export type BackendSchemaInput = SchemaSourceInput;

type BackendDriver =
  | {
      type: "persistent";
      /** Directory of the server runtime's SQLite store. */
      dataPath: string;
    }
  | {
      type: "memory";
    };

type BackendContextSchemaConfig =
  | {
      /** Default app/schema source for the context. */
      app: BackendSchemaSource;
      /** Compiled row-level permissions paired with the app schema. */
      permissions: CompiledPermissions;
    }
  | {
      app?: undefined;
      permissions?: undefined;
    };

export type BackendContextConfig = Omit<AppContext, "schema" | "driver" | "localFirstWaitsMs"> & {
  /** Server runtime driver mode and storage location. */
  driver: BackendDriver;
  /** @internal How the runtime opens its server socket (a backend client's credentialed one). */
  webSocket?: WebSocketConstructor;
  /** How this backend keeps the connections of the users it acts for. */
  userConnections?: UserConnectionOptions;
  /**
   * The id of the published permissions bundle this backend's link is
   * pinned to (what `deploy()` returned), as createJazz pins its own. The
   * users it acts for are checked by that bundle's permissions; an unpinned
   * link can only act as itself.
   */
  bundle?: string;
} & BackendContextSchemaConfig;

/**
 * @internal A memory handle retains its node, and that node's clock, across
 * failed-transition reopen: its runtimes reuse one pooled node rather than
 * minting a new one per open.
 */
export interface BackendNodeClock {
  /** The pooled node, a random version-4 UUID. */
  node: Uint8Array;
  initialHighWater?: bigint;
  closed(highWater: bigint): void;
}

type FlushableRuntime = Runtime & { flush?: () => void };

/** The environment a backend context opens the app in when its config names none. */
export const DEFAULT_ENVIRONMENT = "dev";

/** Pre-listener mutation errors a backend context retains for its first listener. */
export const MAX_PENDING_MUTATION_ERROR_EVENTS = 256;

/**
 * Unsettled writes a backend context tracks for routing. Beyond the cap (say,
 * while the sync server is down), new writes go untracked: a rejection of
 * one is then treated as untraceable and reaches only backend-global `Db`s,
 * never another user's.
 */
export const MAX_UNSETTLED_WRITE_ROUTES = 65_536;

/**
 * How long a rejected write's route is kept for its mutation-error event when
 * a `wait()` may have claimed the rejection (and no event will come).
 */
const REJECTED_WRITE_ROUTE_GRACE_MS = 60_000;

/**
 * What a backend `Db` writes as: its explicit `Session` object (compared by
 * reference) and attribution.
 */
interface BackendWriter {
  session: Session | undefined;
  attribution: string | undefined;
}

interface BackendMutationErrorSink {
  hasMutationErrorListeners(): boolean;
  deliverMutationError(event: MutationErrorEvent): void;
  /** Whether writes made as `writer` are this facade's writes. */
  writesAs(writer: BackendWriter): boolean;
  /**
   * A facade with no per-request identity (`db()`, `asBackend()`): it also
   * receives rejections that cannot be traced to the facade that made them.
   */
  readonly backendGlobal: boolean;
}

/** The user a source's store and connection belong to, for good. */
interface ConnectionUser {
  readonly session: Session;
  /** When the caller established who the user is (Unix ms): what `revokeUser` is compared with. */
  readonly authenticatedAt: number;
  /** What {@link userKey} says of them. */
  readonly access: string;
  /** What handles find the source by: `access`, or that and its sign-in's time. */
  readonly key: string;
  /** A device account's own verified proof, which its store opens under. */
  proof: ReturnType<typeof verifiedLocalFirstRequestProof>;
}

/** @internal Writes the server hasn't answered. */
export interface PendingBackendUploads {
  /** In the client's own store, which a persistent driver keeps. */
  own: number;
  /** In the stores of the users it acts for, which are always in memory. */
  users: number;
}

function addUploads(a: UploadStatus, b: UploadStatus): UploadStatus {
  const oldest = [a.oldestPendingAt, b.oldestPendingAt].filter((at) => at !== null);
  return {
    pending: a.pending + b.pending,
    oldestPendingAt: oldest.length > 0 ? Math.min(...oldest) : null,
    rejected: a.rejected + b.rejected,
    lastRejection:
      a.lastRejection && (!b.lastRejection || a.lastRejection.at > b.lastRejection.at)
        ? a.lastRejection
        : b.lastRejection,
    pendingRevision: a.pendingRevision + b.pendingRevision,
  };
}

/** Refused writes a user's source remembers for waits made after its store closed. */
const MAX_REMEMBERED_REFUSALS = 1_024;

const MAX_REMEMBERED_ENDED_LOGINS = 10_000;

const loginOf = ({ issuer, user_id }: Pick<Session, "issuer" | "user_id">) =>
  JSON.stringify([issuer, user_id]);

/** What a device account's use fails with once `proof` expired, as native code says it. */
function expiredProof(proof: ConnectionUser["proof"]): Error | undefined {
  if (!proof) return undefined;
  const exp = proofExpiry(proof);
  const now = Math.floor(Date.now() / 1000);
  return exp <= now ? new Error(`token expired: exp=${exp}, now=${now}`) : undefined;
}

/**
 * `session` as its user's own connection states it. The issuer decides
 * whether it is a device account's, whatever mode the caller gave: the two
 * can't disagree on a connection.
 */
function connectionSession(session: Session): Session {
  const device = session.issuer === LOCAL_FIRST_JWT_ISSUER;
  const authMode = device
    ? "device-account"
    : session.authMode === "device-account"
      ? "external"
      : session.authMode;
  return authMode === session.authMode ? session : { ...session, authMode };
}

/** `session` as the server receives it: its JSON form. */
function statedSession(session: Session): Session {
  return JSON.parse(
    JSON.stringify(session, (_, value) => {
      if (typeof value === "bigint")
        throw new TypeError("forUser: a claim is a bigint, which JSON can't carry: pass a string");
      return value;
    }),
  );
}

/**
 * Everything that decides what a user may read: two calls share a connection
 * only when all of it is equal. `stated` is a {@link statedSession}, so this
 * tells apart whatever the server can.
 */
function userKey(stated: Session, bundle: string | undefined): string {
  const sorted = (value: unknown): unknown =>
    Array.isArray(value)
      ? ["list", value.map(sorted)]
      : value !== null && typeof value === "object"
        ? [
            "object",
            Object.entries(value)
              .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
              .map(([name, entry]) => [name, sorted(entry)]),
          ]
        : value;
  return JSON.stringify([
    stated.issuer,
    stated.user_id,
    stated.account_id ?? null,
    stated.authMode ?? null,
    sorted(stated.claims ?? {}),
    bundle ?? null,
  ]);
}

class BackendRuntimeSource extends RuntimeSource<DbConfig> implements UserConnection {
  /** The users' sources whose stores are open. */
  private readonly users = new Set<BackendRuntimeSource>();
  /** The one of them the next `forUser` with the same access shares, by {@link userKey}. */
  private readonly shared = new Map<string, BackendRuntimeSource>();
  /** Which of them are connected, and which wait. */
  private readonly connections: UserConnections;
  private readonly demandListeners = new Set<() => void>();
  /** How a user's client opens again after it closed while idle. */
  private reopen?: RuntimeClientContext<DbConfig>;
  private openedWith?: RuntimeClientContext<DbConfig>;
  /** Its store opened before: later sign-ins get a connection that states their own time. */
  private opened = false;
  private closing?: Promise<void>;
  /** The core refused this user's session (a revocation): only a new sign-in opens another. */
  private refusal?: Error;
  /** The current code still holds a client it just asked for. */
  private handedOut = false;
  /** How many open `Db`s use this user's store. */
  private handles = 0;
  private refusals = new Map<TxId, Error>();
  /** What the server refused in stores that closed since: they have nothing pending. */
  private settledUploads: UploadStatus = NO_UPLOADS;
  private readonly statusListeners = new Set<() => void>();
  private statusWatch?: AbortController;
  /** How many of the server's refusals this source heard of since its store opened. */
  private refusalsHeard = 0;
  /** It refused more since its store opened than {@link refusals} holds. */
  private refusalsForgotten = false;
  private unwatchProof?: () => void;
  /** When each login's sessions were last ended here (Unix ms). */
  private readonly ended = new Map<string, number>();

  /** The source of `session`'s own store and connection, shared by callers with the same access. */
  forUser(from: Session, authenticatedAt: number): BackendRuntimeSource {
    this.assertOpen();
    const session = statedSession(connectionSession(from));
    const proof = verifiedLocalFirstRequestProof(from);
    if (proof && proof.appId !== this.config.appId)
      throw new Error("Device account request proof does not match the backend runtime");
    if (!proof && session.issuer === LOCAL_FIRST_JWT_ISSUER)
      throw new Error("forUser: a device account's session must come from jazz.sessionFor");
    const access = userKey(session, this.config.bundle);
    return this.userSource({ session, authenticatedAt, access, proof });
  }

  /** The source a sign-in shares: one whose connection states no later time than its own. */
  private userSource(user: Omit<ConnectionUser, "key">): BackendRuntimeSource {
    const { session, authenticatedAt, access, proof } = user;
    let key = access;
    let open = this.shared.get(key);
    // A session from before the connection's, or from before its login's
    // were ended, states its own time: only calls with that one share it.
    const ended = this.ended.get(loginOf(session)) ?? -Infinity;
    if (authenticatedAt <= ended || (open && authenticatedAt < open.owner!.authenticatedAt)) {
      key = `${access} at ${authenticatedAt}`;
      open = this.shared.get(key);
    }
    if (open) {
      if (proof) open.renewProof(proof);
      return open;
    }
    const owner: ConnectionUser = { ...user, key };
    return new BackendRuntimeSource(
      { ...this.config, driver: { type: "memory" } },
      `${this.nodeIdentityScope}:user`,
      undefined,
      undefined,
      owner,
      this,
    );
  }

  /** @internal Whether the server refused this user's session, but not one from `authenticatedAt`. */
  refusedBefore(authenticatedAt: number): boolean {
    return this.refusal !== undefined && authenticatedAt > this.owner!.authenticatedAt;
  }

  /** @internal The source a handle from `authenticatedAt` goes on with once this one is refused. */
  successor(authenticatedAt: number): BackendRuntimeSource {
    const parent = this.parent!;
    parent.assertOpen();
    const next = parent.userSource({ ...this.owner!, authenticatedAt });
    next.openUser(this.openedWith!);
    return next;
  }

  /** A device's newer proof lets its handles go on for longer. */
  private renewProof(proof: NonNullable<ConnectionUser["proof"]>): void {
    const held = this.owner!.proof;
    if (held && proofExpiry(held) >= proofExpiry(proof)) return;
    this.owner!.proof = proof;
    if (this.client) this.watchProof();
  }

  /** End the live reads of a device account when its proof expires. */
  private watchProof(): void {
    this.unwatchProof?.();
    const { proof } = this.owner!;
    if (!proof) return;
    this.unwatchProof = startTimer(
      () => {
        const expired = expiredProof(proof);
        if (expired) this.client?.endSubscriptions(expired);
        else this.watchProof();
      },
      proofExpiry(proof) * 1000 - Date.now(),
    );
  }

  /** @internal The next `forUser` for this login opens a connection of its own. */
  stopSharingUser({ issuer, subject }: { issuer: string; subject: string }): void {
    if (this.ended.size >= MAX_REMEMBERED_ENDED_LOGINS)
      this.ended.delete(this.ended.keys().next().value!);
    this.ended.set(loginOf({ issuer, user_id: subject }), Date.now());
    for (const source of [...this.shared.values()]) {
      const { session } = source.owner!;
      if (session.issuer === issuer && session.user_id === subject) this.stopSharing(source);
    }
  }

  /** @internal How many users' connections are open. */
  get openUserConnections(): number {
    return this.connections.size;
  }

  /** @internal See {@link UserConnection}. */
  get user(): string {
    return loginOf(this.owner!.session);
  }

  /** @internal See {@link UserConnection}. */
  inUse(): boolean {
    // A refusal is counted before its event arrives, which the listeners and
    // the waits made after it closes still need.
    const refused = this.runtime?.uploadStatus?.().rejected ?? 0;
    return this.handedOut || refused > this.refusalsHeard || this.busy();
  }

  private busy(): boolean {
    return this.client?.busy(this.refusal !== undefined) ?? false;
  }

  /** @internal See {@link UserConnection}. */
  connect(): void {
    if (this.client && !this.isDisconnected) this.connectBackendTransport(this.client);
  }

  /** @internal See {@link UserConnection}. */
  carries(): ReturnType<UserConnection["carries"]> {
    return this.client?.carries(this.refusal !== undefined) ?? "nothing";
  }

  /** @internal See {@link UserConnection}. */
  async disconnect(): Promise<void> {
    await this.client?.disconnectTransport();
  }

  /**
   * @internal See {@link UserConnection}. Drops every row in the store: the
   * next use opens both afresh.
   */
  close(): Promise<void> {
    this.parent!.forgetUser(this);
    this.settleStatus();
    this.unwatchProof?.();
    const { client, runtime, refusals, refusal } = this;
    this.client = undefined;
    this.runtime = undefined;
    this.initializedSchemaJson = undefined;
    this.refusals = new Map();
    this.refusalsHeard = 0;
    const forgotten = this.refusalsForgotten;
    this.refusalsForgotten = false;
    this.closing = (async () => {
      const lost = refusal && client ? await this.writesLost(client, runtime, refusal) : [];
      for (const id of lost.slice(0, MAX_REMEMBERED_REFUSALS)) refusals.set(id, refusal!);
      await client?.retire(refusals, forgotten || lost.length > MAX_REMEMBERED_REFUSALS);
    })();
    return this.closing;
  }

  /** The writes the server never answered before it ended this user's session, each reported. */
  private async writesLost(
    client: JazzClient,
    runtime: Runtime | undefined,
    { message }: Error,
  ): Promise<TxId[]> {
    if (!(runtime instanceof NativeRuntimeAdapter)) return [];
    const lost = await runtime.unansweredWrites();
    const code = "write_rejected";
    for (const transactionId of lost) {
      if (client.reportedWrites.has(transactionId)) continue;
      this.routeMutationError({
        code,
        reason: message,
        transaction: {
          transactionId,
          kind: "mergeable",
          sealed: true,
          latestSettlement: { kind: "rejected", transactionId, code, reason: message },
        },
      });
    }
    return lost;
  }

  /** This user's store closes: keep what the server refused in it. */
  private settleStatus(): void {
    this.unwatchStatus();
    const last = { ...(this.runtime?.uploadStatus?.() ?? NO_UPLOADS) };
    // Nothing pending can still be accepted.
    if (this.refusal && last.pending > 0) {
      last.rejected += last.pending;
      last.lastRejection = {
        code: "write_rejected",
        message: this.refusal.message,
        at: Date.now(),
      };
    }
    last.pending = 0;
    last.oldestPendingAt = null;
    this.settledUploads = addUploads(this.settledUploads, last);
    this.parent!.settledUploads = addUploads(this.parent!.settledUploads, last);
    // Once it is gone.
    queueMicrotask(() => this.notifyStatus());
  }

  private forgetUser(source: BackendRuntimeSource): void {
    this.users.delete(source);
    this.stopSharing(source);
  }

  private stopSharing(source: BackendRuntimeSource): void {
    const { key } = source.owner!;
    if (this.shared.get(key) === source) this.shared.delete(key);
  }

  /** The client of a user's source, opened again if it closed while idle. */
  userClient(): JazzClient {
    this.assertOpen();
    const parent = this.parent!;
    parent.assertOpen();
    if (!this.reopen) throw new Error("a user's client was never opened");
    // A device account acts only while its proof holds, open store or not.
    const expired = expiredProof(this.owner!.proof);
    if (expired) throw expired;
    this.handedOut = true;
    setTimeout(() => {
      this.handedOut = false;
    }, 0);
    parent.connections.touch(this);
    if (this.client) return this.client;
    let client: JazzClient;
    try {
      client = this.createClient(this.reopen);
    } catch (error) {
      this.initializedSchemaJson = undefined;
      parent.connections.forget(this);
      throw error;
    }
    parent.users.add(this);
    this.watchProof();
    const { key } = this.owner!;
    if (!this.opened && !this.refusal && !parent.shared.has(key)) parent.shared.set(key, this);
    this.opened = true;
    client.onServerDemand(() => {
      for (const listener of [...parent.demandListeners]) listener();
    });
    this.isDisconnected ||= parent.isDisconnected;
    client.takeTurns({
      admission: (options) =>
        this.isDisconnected ? undefined : parent.connections.admission(this, options),
      request: (keep) => parent.connections.request(this, keep),
    });
    client.readAfter(() => this.writesElsewhere());
    parent.client?.readAfter(() => parent.writesElsewhere());
    return client;
  }

  /**
   * Which writes a read from this store that starts now waits for: those the
   * backend and the other users it acts for made so far and the server hasn't
   * answered, as it would on one connection. No one user may hold up the
   * others: a write stops counting once its connection is down, and the read
   * goes ahead after `waitMs`. One still queued for a connection never counts.
   */
  private writesElsewhere(): EarlierWrites | undefined {
    const root = this.parent ?? this;
    const writes: Array<(stop: AbortSignal) => Promise<void> | undefined> = [];
    for (const source of [root, ...root.users]) {
      const { runtime } = source;
      if (source === this || !(runtime instanceof NativeRuntimeAdapter)) continue;
      const answered = runtime.pendingWritesAnswered();
      if (!answered) continue;
      const lost = () =>
        source.runtime !== runtime ||
        source.isDisconnected ||
        runtime.remoteLinkState() === "unavailable" ||
        (source !== root && !root.connections.has(source));
      writes.push((stop) => {
        if (lost()) return undefined;
        const ended = new AbortController();
        const signal = AbortSignal.any([stop, ended.signal]);
        runtime.onRemoteLinkStateChange(() => lost() && ended.abort(), signal);
        return answered(signal)
          .catch(() => undefined)
          .finally(() => ended.abort());
      });
    }
    if (writes.length === 0) return undefined;
    const { waitMs } = root.connections.options;
    const own = this.runtime;
    return {
      answered: async ({ signal, withinMs }) => {
        const stop = new AbortController();
        const end = () => stop.abort();
        if (signal?.aborted) return;
        signal?.addEventListener("abort", end, { signal: stop.signal });
        const timer = setTimeout(end, Math.min(waitMs, withinMs ?? waitMs));
        if (withinMs !== undefined && own instanceof NativeRuntimeAdapter) {
          // It shows local data as soon as its own link is down.
          const check = () => own.remoteLinkState() === "unavailable" && end();
          own.onRemoteLinkStateChange(check, stop.signal);
          check();
        }
        try {
          await Promise.all(writes.map((answered) => answered(stop.signal)));
        } finally {
          clearTimeout(timer);
          end();
        }
      },
    };
  }

  /** The client of the backend this user's source belongs to. */
  backendClient(): JazzClient {
    const { client } = this.parent!;
    if (!client) throw new Error("the backend's own client is not open");
    return client;
  }

  /** Open this user's store, connecting it if there is a place for it now. */
  openUser(context: RuntimeClientContext<DbConfig>): void {
    this.openedWith ??= context;
    this.reopen ??= {
      ...context,
      onAuthFailure: (reason, message) => {
        this.refusal = new Error(message ?? `the server ended this user's session: ${reason}`);
        this.parent!.stopSharing(this);
        this.client?.endSubscriptions(this.refusal);
        context.onAuthFailure(reason, message);
      },
    };
    this.userClient();
    this.parent!.connections.request(this, false);
  }

  override textAnchors(): TextAnchors {
    return textAnchorsFrom({
      captureTextAnchor: backendNative().captureTextAnchor,
      captureTextRange: backendNative().captureTextRange,
      resolveTextAnchor: backendNative().resolveTextAnchor,
      resolveTextRange: backendNative().resolveTextRange,
    });
  }

  private initializedSchemaJson?: string;
  private runtime?: FlushableRuntime;
  private client?: JazzClient;
  private backendSyncEnabled = false;
  private isDisconnected = false;
  private reconnectWaiters = new Set<{
    resolve: () => void;
    reject: (error: Error) => void;
  }>();
  private explicitOfflineListeners = new Map<
    (offline: boolean) => void,
    { signal: AbortSignal; onAbort: () => void }
  >();
  private transportTransition: Promise<void> = Promise.resolve();
  private shutdownState: "open" | "closing" | "closed" = "open";
  private shutdownPromise?: Promise<void>;
  private gracefulWait?: object;
  /**
   * Every backend `Db` facade shares this source's single runtime, so the
   * source routes each rejection to the facades that write as the identity
   * (session and attribution) that made the write, never to another
   * user's. The source holds facades only weakly: a per-request `Db` that is
   * dropped takes its listeners (and whatever they capture) with it, instead
   * of living as long as the context.
   */
  private readonly mutationErrorSinks = new Set<WeakRef<BackendMutationErrorSink>>();
  /**
   * Who made each write that is still unsettled, recorded while any facade
   * listens for rejections. An entry ends when the write is accepted, or
   * with its rejection's event. Bounded by {@link MAX_UNSETTLED_WRITE_ROUTES}.
   */
  private readonly unsettledWriters = new Map<TxId, BackendWriter>();
  /**
   * Rejections that cannot be traced to the facade that made them, while no
   * backend-global facade has a listener (for example, persisted in-flight
   * writes settled during startup replay). They drain to the first
   * backend-global facade (`db()`, `asBackend()`) that registers a listener,
   * never to a per-request one. Bounded: beyond the cap, the events are still
   * logged as unhandled but only counted, not retained.
   */
  private readonly pendingMutationErrorEvents: MutationErrorEvent[] = [];
  private droppedMutationErrorEvents = 0;

  constructor(
    private readonly config: BackendContextConfig,
    private readonly nodeIdentityScope: string,
    private readonly nodeIdentity?: Uint8Array,
    private readonly nodeClock?: BackendNodeClock,
    private readonly owner?: ConnectionUser,
    private readonly parent?: BackendRuntimeSource,
  ) {
    super();
    this.connections = new UserConnections(resolveUserConnectionOptions(config.userConnections));
    this.nativeConnection = {
      configured: () => !!this.config.serverUrl,
      disconnect: () => this.disconnectTransport(),
      reconnect: () => this.reconnectTransport(),
      isExplicitlyOffline: () => this.isDisconnected,
      waitForTransportTransition: () => this.waitForTransportTransition(),
      waitForReconnect: (signal) => this.waitForReconnect(signal),
      onExplicitOfflineChange: (listener, signal) => {
        if (signal.aborted) return;
        const onAbort = () => this.explicitOfflineListeners.delete(listener);
        this.explicitOfflineListeners.set(listener, { signal, onAbort });
        signal.addEventListener("abort", onAbort, { once: true });
      },
    };
  }

  /** Whether work on this source's client needs the server now (see `JazzClient.needsServer`). */
  needsServer(): boolean {
    if (this.client?.needsServer()) return true;
    for (const user of this.users) if (user.needsServer()) return true;
    return false;
  }

  /** Call `listener` whenever work starts on this source's client that needs the server. */
  onServerDemand(listener: () => void): () => void {
    if (!this.client) throw new Error("onServerDemand: the context has no client yet");
    const own = this.client.onServerDemand(listener);
    this.demandListeners.add(listener);
    return () => {
      own();
      this.demandListeners.delete(listener);
    };
  }

  get currentRuntime(): FlushableRuntime | undefined {
    return this.runtime;
  }

  /** A user's `Db` reports the backend's own link while the user's connection is closed. */
  override sharedClient(): JazzClient | undefined {
    return this.client ?? this.parent?.client;
  }

  /** The uploads of this store, and of its users'. */
  override uploadStatus(): UploadStatus {
    let total = this.settledUploads;
    for (const source of [this, ...this.users])
      total = addUploads(total, source.runtime?.uploadStatus?.() ?? NO_UPLOADS);
    return total;
  }

  override pendingUploadRows(table: string): readonly string[] | null {
    const rows = new Set<string>();
    for (const { runtime } of [this, ...this.users]) {
      const own = runtime?.pendingUploadRows?.(table);
      if (runtime && !own) return null;
      for (const id of own ?? []) rows.add(id);
    }
    return [...rows].sort();
  }

  /** One feed for the backend and its users, whose stores come and go. */
  override onSyncStatusChange(listener: () => void, signal: AbortSignal): void {
    if (this.parent) return this.parent.onSyncStatusChange(listener, signal);
    if (signal.aborted) return;
    // Each registration its own, also of one listener twice.
    const call = () => listener();
    this.statusListeners.add(call);
    signal.addEventListener(
      "abort",
      () => {
        this.statusListeners.delete(call);
        if (this.statusListeners.size === 0)
          for (const source of [this, ...this.users]) source.unwatchStatus();
      },
      { once: true },
    );
    for (const source of [this, ...this.users]) source.watchStatus();
  }

  /** Follow this store's status while anyone listens to the backend's or a user's. */
  private watchStatus(): void {
    const { statusListeners } = this.parent ?? this;
    if (this.statusWatch || !this.runtime || statusListeners.size === 0) return;
    this.statusWatch = new AbortController();
    this.runtime.onSyncStatusChange?.(() => this.notifyStatus(), this.statusWatch.signal);
  }

  private unwatchStatus(): void {
    this.statusWatch?.abort();
    this.statusWatch = undefined;
  }

  private notifyStatus(): void {
    for (const listener of [...(this.parent ?? this).statusListeners]) listener();
  }

  /** @internal Another `Db` uses this user's store. */
  hold(): void {
    this.handles++;
  }

  /** @internal One of them shut down: with the last, the connection closes once nothing uses it. */
  letGo(): void {
    this.handles--;
    if (this.handles === 0) this.parent!.connections.release(this);
  }

  /** @internal Wait for this user's writes without stopping the other `Db`s that use the store. */
  async waitForUploads(signal: AbortSignal): Promise<void> {
    if (this.runtime instanceof NativeRuntimeAdapter)
      await this.runtime.waitForPendingWrites("global", { signal });
  }

  encryptionFor(db: Db): Encryption | undefined {
    const { app } = this.config;
    const runtime = this.runtime;
    if (app && runtime instanceof NativeRuntimeAdapter && declaresEncryption(app)) {
      return keylessEncryption(db, resolveSchemaSource(app), runtime);
    }
  }

  /** Uploads the core hasn't answered: from this store, and from its users'. */
  pendingUploads(): PendingBackendUploads {
    let users = 0;
    for (const user of this.users) users += user.pendingUploads().own;
    return { own: this.runtime?.uploadStatus?.().pending ?? 0, users };
  }

  admitSession(session: Session): void {
    this.assertOpen();
    const proof = verifiedLocalFirstRequestProof(session);
    if (!proof) return;
    if (proof.appId !== this.config.appId || !(this.runtime instanceof NativeRuntimeAdapter)) {
      throw new Error("Device account request proof does not match the backend runtime");
    }
    this.runtime.admitLocalFirstSession(
      session,
      proof.token,
      proof.audience ?? this.config.appId,
      proof.publishedKey,
    );
  }

  override createClient({
    config,
    schema,
    migrations,
    onAuthFailure,
  }: RuntimeClientContext<DbConfig>): JazzClient {
    this.assertOpen();
    const hasSeparatePermissionsBundle = this.config.permissions !== undefined;
    const schemaJson = serializeRuntimeSchema(schema, {
      loadedPolicyBundle: hasSeparatePermissionsBundle,
    });

    if (this.client) {
      if (this.initializedSchemaJson !== schemaJson) {
        throw new Error(
          "JazzContext is already initialized with a different schema. Create a separate context for each schema/app.",
        );
      }
      return this.client;
    }

    this.initializedSchemaJson = schemaJson;
    const env = this.config.env ?? DEFAULT_ENVIRONMENT;
    // SYSTEM provenance names this stable node. A persistent store keeps its
    // transaction counter, so it writes as that node too. A memory store
    // starts its counter over on every open, so it writes as a random node:
    // its handle's pooled one (with that node's clock), or else a fresh one
    // (transaction ids are `seq@node`).
    const systemNode =
      this.nodeIdentity ??
      deterministicBytes(`${this.config.appId}:${env}:${this.nodeIdentityScope}:node`);
    const persistent = this.config.driver.type === "persistent";
    const keyless = this.config.app
      ? keylessBackend(this.config.app, this.config.appId, env)
      : undefined;
    if (this.owner) {
      const { session, proof } = this.owner;
      const author = authorBytesForSession(session);
      // An ordinary client's store, opened as the user and never as SYSTEM: it
      // holds only what the core serves this session.
      this.runtime = new NativeRuntimeAdapter(
        backendNative().Db,
        schema,
        randomNodeUuidBytes(),
        author,
        1,
        false,
        {
          ...(proof
            ? {
                selfSignedClientProof: {
                  token: proof.token,
                  appId: proof.audience ?? this.config.appId,
                  claimedAuthor: new TextDecoder().decode(author),
                  publishedKey: proof.publishedKey,
                },
              }
            : {}),
          readAuthorizationHost: "client-local",
          reportsConnecting: true,
          webSocket: this.config.webSocket,
          slowQueryLog: {
            appId: this.config.appId,
            thresholdMs: this.config.slowQueryThresholdMs,
          },
          subscriptionBacklogRows: this.config.subscriptionBacklogRows,
          migrations,
          plainEntries: this.config.app
            ? declaredEntries(resolveSchemaSource(this.config.app))
            : undefined,
          keyless,
        },
      );
    } else
      this.runtime = new NativeRuntimeAdapter(
        backendNative().Db,
        schema,
        persistent ? systemNode : (this.nodeClock?.node.slice() ?? randomNodeUuidBytes()),
        authorBytesForSession({
          issuer: "https://jazz.invalid",
          user_id: "backend-open",
        }),
        1,
        true,
        {
          ...(this.config.driver.type === "persistent"
            ? { persistentPath: this.config.driver.dataPath }
            : {}),
          readAuthorizationHost: "trusted-serving",
          backendMode: true,
          systemNode,
          webSocket: this.config.webSocket,
          slowQueryLog: {
            appId: this.config.appId,
            thresholdMs: this.config.slowQueryThresholdMs,
          },
          subscriptionBacklogRows: this.config.subscriptionBacklogRows,
          migrations,
          plainEntries: this.config.app
            ? declaredEntries(resolveSchemaSource(this.config.app))
            : undefined,
          keyless,
        },
      );

    if (this.nodeClock?.initialHighWater !== undefined) {
      if (!(this.runtime instanceof NativeRuntimeAdapter))
        throw new Error("Backend node clock requires the native runtime");
      this.runtime.seedForegroundTxTimeHighWater(this.nodeClock.initialHighWater);
    }
    this.client = JazzClient.connectWithRuntime(
      this.runtime,
      {
        appId: clientScope(config),
        schema,
        serverUrl: config.serverUrl,
        env: config.env,
        jwtToken: config.jwtToken,
        backendSecret: this.config.backendSecret,
        adminSecret: config.adminSecret,
        cookieSession: this.owner?.session ?? config.cookieSession,
        localFirstWaitsMs: config.localFirstWaitsMs,
      },
      { onAuthFailure },
    );
    this.client.onMutationError((event) => this.handleMutationError(event), {
      includeHandled: true,
    });
    this.client.observeCommittedWrites((txId, session, attribution) =>
      this.recordWriter(txId, { session, attribution }),
    );
    this.watchStatus();
    return this.client;
  }

  /**
   * @internal Register a facade that now has mutation-error listeners and
   * hand it any rejections that arrived while nobody was listening.
   */
  attachMutationErrorSink(sink: WeakRef<BackendMutationErrorSink>): void {
    this.mutationErrorSinks.add(sink);
    const target = sink.deref();
    if (!target?.backendGlobal) return;
    const dropped = this.droppedMutationErrorEvents;
    this.droppedMutationErrorEvents = 0;
    const pending = this.pendingMutationErrorEvents.splice(0);
    if (dropped > 0) {
      console.error(
        `Jazz dropped ${dropped} unhandled mutation error(s) that arrived before a listener was attached; each was logged when it arrived.`,
      );
    }
    for (const event of pending) target.deliverMutationError(event);
  }

  /** @internal A facade whose last listener was removed, or that shut down. */
  detachMutationErrorSink(sink: WeakRef<BackendMutationErrorSink>): void {
    this.mutationErrorSinks.delete(sink);
  }

  private listeningSinks(): BackendMutationErrorSink[] {
    const targets: BackendMutationErrorSink[] = [];
    for (const sink of this.mutationErrorSinks) {
      const target = sink.deref();
      if (target?.hasMutationErrorListeners()) targets.push(target);
      else this.mutationErrorSinks.delete(sink);
    }
    return targets;
  }

  private anySinkListening(): boolean {
    for (const sink of this.mutationErrorSinks) {
      if (sink.deref()?.hasMutationErrorListeners()) return true;
    }
    return false;
  }

  /**
   * Remember who made `txId` until it settles, so its rejection reaches only
   * that writer's facades. Skipped while nobody listens: such a rejection is
   * unhandled wherever it would go.
   */
  private recordWriter(txId: TxId, writer: BackendWriter): void {
    const runtime = this.runtime;
    if (!runtime || this.unsettledWriters.size >= MAX_UNSETTLED_WRITE_ROUTES) return;
    if (!this.anySinkListening()) return;
    this.unsettledWriters.set(txId, writer);
    const forget = () => {
      if (this.unsettledWriters.get(txId) === writer) this.unsettledWriters.delete(txId);
    };
    // Observe only: the rejection stays with the app's own wait or its
    // mutation-error event. Global is the authority's verdict; with no
    // server, this runtime is the authority.
    runtime
      .waitForTransaction(txId, this.config.serverUrl ? "global" : "local", {
        observeOnly: true,
      })
      .then(forget, () => {
        // Usually the event follows and ends the entry. A wait that claimed
        // the rejection means no event comes, so do not keep it forever.
        const timer = setTimeout(forget, REJECTED_WRITE_ROUTE_GRACE_MS);
        (timer as { unref?: () => void }).unref?.();
      });
  }

  private handleMutationError(event: MutationErrorEvent): void {
    const txId = event.transaction.transactionId;
    if (this.owner) {
      // A write refused on this side is reported too, and not counted there.
      const refused = this.runtime?.uploadStatus?.().rejected ?? 0;
      this.refusalsHeard = Math.min(this.refusalsHeard + 1, refused);
      this.refusals.set(txId, new PersistedWriteRejectedError(txId, event.code, event.reason));
      if (this.refusals.size > MAX_REMEMBERED_REFUSALS) {
        this.refusals.delete(this.refusals.keys().next().value!);
        this.refusalsForgotten = true;
      }
    }
    this.routeMutationError(event);
  }

  private routeMutationError(event: MutationErrorEvent): void {
    const txId = event.transaction.transactionId;
    const writer = this.unsettledWriters.get(txId);
    this.unsettledWriters.delete(txId);
    const listening = this.listeningSinks();
    // A rejection a wait reported goes only to listeners that asked for
    // handled ones (the sinks filter), and is never kept or logged.
    if (event.handled) {
      const targets = writer
        ? listening.filter((target) => target.writesAs(writer))
        : listening.filter((target) => target.backendGlobal);
      for (const target of targets) target.deliverMutationError(event);
      return;
    }
    if (writer) {
      // The write's own facades, or nobody: never another user's.
      const targets = listening.filter((target) => target.writesAs(writer));
      if (targets.length === 0) console.error("Unhandled Jazz mutation error", event);
      for (const target of targets) target.deliverMutationError(event);
      return;
    }
    // Not traceable to a facade (made by an earlier process, or before any
    // listener existed): only backend-global facades may see it.
    const targets = listening.filter((target) => target.backendGlobal);
    if (targets.length === 0) {
      console.error("Unhandled Jazz mutation error", event);
      if (this.pendingMutationErrorEvents.length < MAX_PENDING_MUTATION_ERROR_EVENTS) {
        this.pendingMutationErrorEvents.push(event);
      } else {
        this.droppedMutationErrorEvents += 1;
      }
      return;
    }
    for (const target of targets) target.deliverMutationError(event);
  }

  override async waitForPendingWrites(signal?: AbortSignal): Promise<void> {
    this.assertOpen();
    // Fence every facade while the shared owner settles its existing writes.
    const attempt = {};
    this.gracefulWait = attempt;
    const endDrain = this.connections.drain();
    const release = () => {
      if (this.gracefulWait !== attempt) return;
      this.gracefulWait = undefined;
      endDrain();
    };
    signal?.addEventListener("abort", release, { once: true });
    try {
      if (signal?.aborted) throw new Error("Graceful shutdown cancelled");
      await Promise.all([
        this.runtime instanceof NativeRuntimeAdapter
          ? this.runtime.waitForPendingWrites("global", { signal })
          : undefined,
        ...[...this.users].map((user) => user.waitForPendingWrites(signal)),
      ]);
      // Success keeps the fence until shutdown; failure restores the live source.
    } catch (error) {
      release();
      throw error;
    } finally {
      signal?.removeEventListener("abort", release);
    }
  }

  async shutdown(): Promise<void> {
    if (this.shutdownState === "closed") return;
    if (this.shutdownPromise) return this.shutdownPromise;

    this.shutdownState = "closing";
    this.rejectReconnectWaiters(this.shutdownError());
    this.connections.stop(this.shutdownError());
    if (this.parent && this.runtime) this.settleStatus();
    this.unwatchProof?.();
    this.parent?.forgetUser(this);
    this.parent?.connections.forget(this);
    const client = this.client;
    const shutdown = this.enqueueTransportTransition(async () => {
      await Promise.all([...this.users].map((user) => user.shutdown()));
      await this.connections.ended();
      await this.closing;
      const highWater =
        this.nodeClock && this.runtime instanceof NativeRuntimeAdapter
          ? await this.runtime.quiesceForegroundTxTimeHighWater()
          : (this.nodeClock?.initialHighWater ?? 0n);
      await client?.shutdown();
      this.nodeClock?.closed(highWater);
      this.client = undefined;
      this.runtime = undefined;
      this.initializedSchemaJson = undefined;
      this.backendSyncEnabled = false;
      this.isDisconnected = false;
      this.shutdownState = "closed";
      for (const { signal, onAbort } of this.explicitOfflineListeners.values()) {
        signal.removeEventListener("abort", onAbort);
      }
      this.explicitOfflineListeners.clear();
      this.mutationErrorSinks.clear();
      this.unsettledWriters.clear();
      this.pendingMutationErrorEvents.length = 0;
      this.droppedMutationErrorEvents = 0;
    });
    this.shutdownPromise = shutdown;
    // A failed native close may have partially torn down the runtime. Keep
    // the source terminal and retain the failure rather than admitting a new
    // facade or pretending the old client can be used again.
    await shutdown;
  }

  enableBackendSync(client: JazzClient): void {
    this.assertOpen();
    if (!this.config.serverUrl) return;
    if (!this.config.backendSecret) {
      throw new Error(
        "backendSecret required for request/session-scoped sync when serverUrl is configured.",
      );
    }
    client.asBackend();
    if (this.backendSyncEnabled) return;
    this.backendSyncEnabled = true;
    if (!this.isDisconnected) this.connectBackendTransport(client);
  }

  private connectBackendTransport(client: JazzClient): void {
    if (!this.config.serverUrl) return;
    client.connectTransport(this.config.serverUrl, {
      jwt_token: undefined,
      backend_secret: this.config.backendSecret,
      backend_session: this.owner
        ? {
            ...this.owner.session,
            authenticatedAt: this.owner.authenticatedAt,
            // `sessionFor` verified the device's proof, which a stated session
            // doesn't carry.
            ...(this.owner.proof ? { deviceAccountVouched: true } : {}),
          }
        : this.config.cookieSession,
      ...(this.config.bundle === undefined ? {} : { bundle: this.config.bundle }),
    });
  }

  private async disconnectTransport(): Promise<void> {
    this.assertOpen();
    await this.enqueueTransportTransition(async () => {
      await this.client?.disconnectTransport();
      await Promise.all([...this.users].map((user) => user.disconnectTransport()));
      this.isDisconnected = true;
      this.publishExplicitOfflineState();
    });
  }

  private async reconnectTransport(): Promise<void> {
    this.assertOpen(true);
    await this.enqueueTransportTransition(() => {
      this.isDisconnected = false;
      if (this.owner) {
        if (this.parent!.connections.has(this)) this.connect();
        else if (this.client?.needsServer()) this.parent!.connections.request(this, true);
      } else if (this.client && this.backendSyncEnabled) this.connectBackendTransport(this.client);
      for (const user of this.users) void user.reconnectTransport().catch(() => {});
      this.publishExplicitOfflineState();
    });
    this.resolveReconnectWaiters();
  }

  private async waitForReconnect(signal?: AbortSignal): Promise<void> {
    if (signal?.aborted) return;
    this.assertOpen();
    await this.transportTransition;
    if (signal?.aborted) return;
    this.assertOpen();
    if (!this.isDisconnected) return;
    await new Promise<void>((resolve, reject) => {
      const finish = () => {
        this.reconnectWaiters.delete(waiter);
        signal?.removeEventListener("abort", onAbort);
        resolve();
      };
      const fail = (error: Error) => {
        this.reconnectWaiters.delete(waiter);
        signal?.removeEventListener("abort", onAbort);
        reject(error);
      };
      const onAbort = () => finish();
      signal?.addEventListener("abort", onAbort, { once: true });
      const waiter = { resolve: finish, reject: fail };
      this.reconnectWaiters.add(waiter);
    });
  }

  private async waitForTransportTransition(): Promise<void> {
    this.assertOpen();
    await this.transportTransition;
    this.assertOpen();
  }

  private enqueueTransportTransition(run: () => void | Promise<void>): Promise<void> {
    const transition = this.transportTransition.then(run, run);
    this.transportTransition = transition.catch(() => undefined);
    return transition;
  }

  private publishExplicitOfflineState(): void {
    for (const listener of this.explicitOfflineListeners.keys()) {
      try {
        listener(this.isDisconnected);
      } catch {
        // Observers must not turn a completed transport state change into a
        // failed transition for every scoped Db sharing this source.
      }
    }
  }

  private resolveReconnectWaiters(): void {
    const waiters = [...this.reconnectWaiters];
    this.reconnectWaiters.clear();
    for (const { resolve } of waiters) resolve();
  }

  private rejectReconnectWaiters(error: Error): void {
    const waiters = [...this.reconnectWaiters];
    this.reconnectWaiters.clear();
    for (const { reject } of waiters) reject(error);
  }

  assertOpen(allowSyncRecovery = false): void {
    if (this.shutdownState !== "open" || (this.gracefulWait && !allowSyncRecovery))
      throw this.shutdownError();
  }

  private shutdownError(): Error {
    return new Error("JazzContext is shutting down or has already shut down.");
  }
}

class BackendDb extends Db implements BackendMutationErrorSink {
  private keylessEncryption?: Encryption;
  private encryptionRuntime?: Runtime;

  constructor(
    config: DbConfig,
    private coreSource: BackendRuntimeSource,
    /** Absent on a user's own source, whose client closes while idle. */
    private readonly client: JazzClient | undefined,
    private readonly runtimeSchema: WasmSchema,
    private readonly accessContext: DbAccessContext | null,
    scopedAuthState?: AuthState,
    /** When the caller established who the user is, on a user's own source. */
    private readonly authenticatedAt = 0,
  ) {
    super(
      config,
      coreSource,
      scopedAuthState
        ? {
            initialState: scopedAuthState,
            lockAuthenticatedState: true,
          }
        : undefined,
    );
    if (!client) coreSource.hold();
  }

  /**
   * Leave a connection the server refused for a sign-in older than this
   * `Db`'s: this one's gets another.
   */
  private renew(): void {
    const refused = this.coreSource;
    if (this.client || !refused.refusedBefore(this.authenticatedAt)) return;
    const next = refused.successor(this.authenticatedAt);
    this.coreSource = next;
    this.runtimeSource = next;
    next.hold();
    this.transactions.clear();
    if (this.mutationErrorSinkRef) {
      refused.detachMutationErrorSink(this.mutationErrorSinkRef);
      if (this.hasMutationErrorListeners()) next.attachMutationErrorSink(this.mutationErrorSinkRef);
    }
    refused.letGo();
  }

  /** A read cut off by such a refusal is made again. */
  override async all<T>(query: QueryBuilder<T>, options?: QueryOptions): Promise<T[]> {
    const read = super.all(query, options);
    // Where it reads: another call may move this `Db` on meanwhile.
    const source = this.coreSource;
    try {
      return await read;
    } catch (error) {
      if (this.client || !source.refusedBefore(this.authenticatedAt)) throw error;
      return super.all(query, options);
    }
  }

  /** So is a live read: its opening result replaces what it delivered. */
  protected override subscribeDeltaHere<T extends { id: string }>(
    query: QueryBuilder<T>,
    callbacks: DbDeltaSubscriptionCallbacks<T>,
    options?: InternalDbQueryOptions,
    session?: Session,
  ): SubscriptionHandle {
    if (this.client) return super.subscribeDeltaHere(query, callbacks, options, session);
    const { onDelta, onError } = callbacks;
    let source: BackendRuntimeSource | undefined;
    let stopped = false;
    let delivered = false;
    const open = (): SubscriptionHandle => {
      let replaces = delivered;
      const handle = super.subscribeDeltaHere(
        query,
        {
          onDelta: (delta) => {
            delivered = true;
            onDelta(replaces ? { ...delta, all: delta.all ?? [], reset: true } : delta);
            replaces = false;
          },
          onError: (error) => {
            // The connection ends in the step that then says it was refused.
            queueMicrotask(() => {
              if (stopped) return;
              if (source?.refusedBefore(this.authenticatedAt)) inner = open();
              else onError?.(error);
            });
          },
        },
        options,
        session,
      );
      source = this.coreSource;
      return handle;
    };
    let inner = open();
    const { ready } = inner;
    const stop = () => {
      stopped = true;
      inner();
    };
    return Object.assign(stop, ready ? { ready } : {});
  }

  override canUpdate<T, Init>(
    table: TableProxy<T, Init>,
    id: string,
    data: Partial<Init>,
  ): Promise<PermissionAdvice> {
    return this.advice(table, id, () => super.canUpdate(table, id, data));
  }

  override canDelete<T, Init>(table: TableProxy<T, Init>, id: string): Promise<PermissionAdvice> {
    return this.advice(table, id, () => super.canDelete(table, id));
  }

  /**
   * The server is asked about the row this store holds. A user's holds only
   * what they read or wrote: load the row, and ask again. One the user may
   * not read, or that doesn't exist, they may not write either.
   */
  private async advice<T, Init>(
    table: TableProxy<T, Init>,
    id: string,
    ask: () => Promise<PermissionAdvice>,
  ): Promise<PermissionAdvice> {
    const advice = await ask();
    if (this.client || advice !== "unknown") return advice;
    const session = this.accessContext?.readSession ?? undefined;
    try {
      await loadRow(this.getClient(table._schema), table, id, session, undefined);
    } catch {
      return "unknown";
    }
    const again = await ask();
    if (again !== "unknown") return again;
    return (await this.canRead(table, id)) === "denied" ? "denied" : "unknown";
  }

  /**
   * A user's `Db` shares its store and connection with every other `Db` of
   * that user, so shutting it down ends only what it started: its live
   * queries, and its transactions still open. What it committed uploads.
   */
  protected override async closeRuntime(): Promise<void> {
    if (this.client) return super.closeRuntime();
    this.endLiveQueries();
    const open = [...this.transactions].filter((transaction) => this.isOpen(transaction));
    this.transactions.clear();
    await Promise.all(open.map((transaction) => transaction.rollback().catch(() => {})));
    this.coreSource.letGo();
  }

  protected override drainRuntime(signal: AbortSignal): Promise<void> | undefined {
    return this.client ? super.drainRuntime(signal) : this.coreSource.waitForUploads(signal);
  }

  /** The transactions of a user's `Db` that may be open, to roll back at its shutdown. */
  private readonly transactions = new Set<Transaction<TransactionKind>>();

  private isOpen(transaction: Transaction<TransactionKind>): boolean {
    try {
      const id = transaction.openTransactionId();
      return this.coreSource.sharedClient()?.hasOpenTransaction(id) ?? false;
    } catch {
      return false;
    }
  }

  override createTransaction<TKind extends TransactionKind>(
    kind: TKind,
    prerequisite?: TransactionAdmission,
  ): Transaction<TKind> {
    const transaction = super.createTransaction(kind, prerequisite);
    if (!this.client) {
      for (const earlier of this.transactions)
        if (!this.isOpen(earlier)) this.transactions.delete(earlier);
      this.transactions.add(transaction);
    }
    return transaction;
  }

  /** The shared backend runtime owns uploads outside Db's connection manager. */
  pendingBackendUploads(): PendingBackendUploads {
    return this.coreSource.pendingUploads();
  }

  override get encryption(): Encryption {
    // A user's store that closed while idle opened again as another runtime.
    this.renew();
    if (!this.client) this.coreSource.userClient();
    const runtime = this.coreSource.currentRuntime;
    if (this.encryptionRuntime !== runtime) {
      this.encryptionRuntime = runtime;
      this.keylessEncryption = this.coreSource.encryptionFor(this);
    }
    return this.keylessEncryption ?? super.encryption;
  }

  protected override getAccessContext(): DbAccessContext | null {
    return this.accessContext;
  }

  /** @internal */
  get backendGlobal(): boolean {
    return this.accessContext === null;
  }

  /** @internal Writes pass exactly this context's session and attribution. */
  writesAs(writer: BackendWriter): boolean {
    return (
      writer.session === this.accessContext?.writeSession &&
      writer.attribution === this.accessContext?.attribution
    );
  }

  protected override getClient(_schema: WasmSchema): JazzClient {
    this.renew();
    this.coreSource.assertOpen();
    this.assertOpen();
    return this.client ?? this.coreSource.userClient();
  }

  protected override getCurrentClient(): JazzClient {
    this.renew();
    this.coreSource.assertOpen();
    this.assertOpen();
    return this.client ?? this.coreSource.userClient();
  }

  /** The Inspector's `explain` runs on the backend's own store, for a user too. */
  override explainReadClauses<T, Init>(table: TableProxy<T, Init>, ids: string[]): ExplainedRows {
    const session = this.accessContext?.readSession;
    if (this.client || !session) return super.explainReadClauses(table, ids);
    return this.coreSource.backendClient().explainReadClauses(table._table, ids, session);
  }

  /**
   * The backend's connection manager holds no client, so wait on this
   * `Db`'s: for the writes it makes as its session (or as the backend),
   * reporting only their rejections. With no server this runtime is the
   * authority, and writes settle when made.
   */
  protected override async waitForUpstreamSync(signal: AbortSignal): Promise<void> {
    if (!this.getConfig().serverUrl) return;
    await this.getCurrentClient().waitForSyncAs(
      this.accessContext?.writeSession ?? undefined,
      signal,
    );
  }

  /** Each listener, and whether it asked for handled rejections too. */
  private readonly backendMutationErrorListeners = new Map<
    (event: MutationErrorEvent) => void,
    boolean
  >();
  private mutationErrorSinkRef: WeakRef<BackendMutationErrorSink> | undefined;

  /**
   * Attach a fallback listener for write rejections that are not handled by an
   * active {@link WriteHandle.wait} call.
   *
   * On a backend context, a listener sees rejections of writes made through
   * this `Db`, or through another `Db` of the same context built from the
   * same `Session` object (by reference) and attribution. `db()` and
   * `asBackend()` both write as the backend itself, so they share theirs.
   * Two `forSession()` `Db`s built from separate `Session` objects for the
   * same user do not. It never sees another user's rejection.
   *
   * A `Db` with no per-request identity (`db()`, `asBackend()`) also receives
   * rejections Jazz cannot trace to the `Db` that made the write: writes made
   * while no listener was attached anywhere (or beyond
   * {@link MAX_UNSETTLED_WRITE_ROUTES} unsettled writes), and in-flight writes
   * from an earlier process settled during startup replay. Those that arrive before
   * such a listener exists drain to the first one registered.
   *
   * The context holds this `Db` only weakly, so its listeners are released
   * when the `Db` is dropped, when it shuts down, or via the returned callback.
   * `context.db()` returns a new `Db` on each call, so keep a reference to the
   * `Db` you register on (for example a long-lived `const db = context.db()`);
   * a listener on a `Db` you don't keep stops firing once it is collected.
   *
   * With `{ includeHandled: true }` it also receives the rejections a wait
   * handled, marked `handled: true`, routed the same way.
   *
   * @returns an unsubscribe callback
   */
  override onMutationError(
    listener: (event: MutationErrorEvent) => void,
    options?: MutationErrorListenerOptions,
  ): () => void {
    this.assertOpen();
    const first = this.backendMutationErrorListeners.size === 0;
    this.backendMutationErrorListeners.set(listener, options?.includeHandled === true);
    if (first) {
      if (!this.mutationErrorSinkRef) {
        this.mutationErrorSinkRef = new WeakRef<BackendMutationErrorSink>(this);
        this.onShutdown(() => this.releaseMutationErrorListeners());
      }
      this.coreSource.attachMutationErrorSink(this.mutationErrorSinkRef);
    }
    return () => {
      this.backendMutationErrorListeners.delete(listener);
      if (this.backendMutationErrorListeners.size === 0) this.releaseMutationErrorListeners();
    };
  }

  /** @internal */
  hasMutationErrorListeners(): boolean {
    return this.backendMutationErrorListeners.size > 0;
  }

  /** @internal */
  deliverMutationError(event: MutationErrorEvent): void {
    for (const [listener, includeHandled] of this.backendMutationErrorListeners)
      if (includeHandled || !event.handled) listener(event);
  }

  private releaseMutationErrorListeners(): void {
    this.backendMutationErrorListeners.clear();
    if (this.mutationErrorSinkRef)
      this.coreSource.detachMutationErrorSink(this.mutationErrorSinkRef);
  }
}

/** @internal Count writes at risk when closing a backend client. */
export function pendingBackendUploads(db: Db): PendingBackendUploads {
  return db instanceof BackendDb
    ? db.pendingBackendUploads()
    : { own: db.getSyncStatus().pendingUploads, users: 0 };
}

function assertValidBackendConfig(config: BackendContextConfig): void {
  // Refused here, before any transport opens: a whitespace-only secret is a
  // blank environment variable, not a secret to send.
  if (isWhitespaceOnlySecret(config.backendSecret)) throw new Error(WHITESPACE_BACKEND_SECRET);
  if (config.driver.type === "memory" && !config.serverUrl) {
    throw new Error("driver.type='memory' requires serverUrl.");
  }
}

/**
 * Server-side Jazz context with lazy runtime setup.
 *
 * The first call to `db()`, `asBackend()`, or `forSession()`
 * initializes a NAPI runtime and backing client using the provided app/schema
 * source plus any compiled permissions.
 * Later calls reuse the same initialized runtime.
 */
export class JazzContext {
  private readonly config: BackendContextConfig;
  private readonly defaultSchemaInput?: BackendSchemaInput;
  private readonly nodeIdentityScope: string;
  private readonly coreSource: BackendRuntimeSource;

  constructor(
    config: BackendContextConfig,
    nodeIdentity?: Uint8Array,
    nodeClock?: BackendNodeClock,
  ) {
    assertValidBackendConfig(config);
    this.config = config;
    this.defaultSchemaInput = config.app;
    this.nodeIdentityScope =
      config.driver.type === "persistent"
        ? config.driver.dataPath
        : `memory:${Date.now()}:${Math.random()}`;
    this.coreSource = new BackendRuntimeSource(
      this.config,
      this.nodeIdentityScope,
      nodeIdentity,
      nodeClock,
    );
  }

  /** The migrations the app behind `source` ships (see {@link ClientMigrations}). */
  private shippedMigrations(source?: BackendSchemaInput): ClientMigrations | undefined {
    const selected = source ?? this.defaultSchemaInput;
    return selected ? shippedMigrations(resolveSchemaSource(selected)) : undefined;
  }

  private resolveSchema(source?: BackendSchemaInput): WasmSchema {
    const selected = source ?? this.defaultSchemaInput;
    if (!selected) {
      throw new Error(
        "No schema source provided. Pass `app` to createJazzContext or provide a schema source when calling db()/asBackend()/forSession().",
      );
    }
    const schema = resolveSchemaSource(selected);
    return this.config.permissions
      ? mergePermissionsIntoWasmSchema(schema, this.config.permissions)
      : schema;
  }

  private buildDbConfig(): DbConfig {
    return {
      appId: this.config.appId,
      driver: this.config.driver.type === "memory" ? { type: "memory" } : { type: "persistent" },
      serverUrl: this.config.serverUrl,
      env: this.config.env,
      jwtToken: this.config.jwtToken,
      adminSecret: this.config.adminSecret,
    };
  }

  private wrapDb(
    client: JazzClient,
    schema: WasmSchema,
    accessContext: DbAccessContext | null = null,
    backendScoped = false,
  ): Db {
    const session = accessContext?.writeSession;
    if (session) this.coreSource.admitSession(session);
    return new BackendDb(
      this.buildDbConfig(),
      this.coreSource,
      client,
      schema,
      accessContext,
      backendScoped
        ? {
            authMode: session?.authMode ?? "external",
            session: session ? withCanonicalUser(session) : null,
          }
        : undefined,
    );
  }

  /**
   * Get the shared Jazz client, lazily creating it on first access.
   */
  private getClient(source?: BackendSchemaInput): JazzClient {
    const schema = this.resolveSchema(source);
    return this.coreSource.createClient({
      config: this.buildDbConfig(),
      schema,
      migrations: this.shippedMigrations(source),
      onAuthFailure: () => {},
    });
  }

  private getClientAndSchema(source?: BackendSchemaInput): {
    client: JazzClient;
    schema: WasmSchema;
  } {
    const schema = this.resolveSchema(source);
    const client = this.coreSource.createClient({
      config: this.buildDbConfig(),
      schema,
      migrations: this.shippedMigrations(source),
      onAuthFailure: () => {},
    });
    return { client, schema };
  }

  /**
   * Get the shared high-level `Db` for this context with no per-request session attached.
   */
  db(source?: BackendSchemaInput): Db {
    const { client, schema } = this.getClientAndSchema(source);
    return this.wrapDb(client, schema);
  }

  /** @internal Display admitted SYSTEM provenance without passing it as policy authority. */
  openBackendAccount(session: Session): Db {
    const { client, schema } = this.getClientAndSchema();
    this.enableBackendSyncIfConfigured(client);
    return new BackendDb(this.buildDbConfig(), this.coreSource, client, schema, null, {
      authMode: "external",
      session: withCanonicalUser(session),
    });
  }

  /**
   * Get a backend-scoped `Db` authenticated with `backendSecret`.
   */
  asBackend(source?: BackendSchemaInput): Db {
    const { client, schema } = this.getClientAndSchema(source);
    this.enableBackendSyncIfConfigured(client);
    return this.wrapDb(client, schema, null, true);
  }

  /**
   * Build a backend-scoped `Db` that stamps write provenance as one issuer/subject pair
   * without evaluating permissions as that user.
   */
  withAttribution(issuer: string, subject: string, source?: BackendSchemaInput): Db {
    const { client, schema } = this.getClientAndSchema(source);
    this.enableBackendSyncIfConfigured(client);
    return this.wrapDb(
      client,
      schema,
      DbAccessContext.forAttribution(canonicalAuthorSubject(issuer, subject)),
      true,
    );
  }

  /**
   * Enable backend-authenticated sync for a scoped `Db` when this context is connected
   * to a sync server. Local-only runtimes can scope sessions without backend auth.
   */
  private enableBackendSyncIfConfigured(client: JazzClient): void {
    this.coreSource.enableBackendSync(client);
  }

  /**
   * Build a backend-scoped `Db` that stamps write provenance using the
   * principal in `session` without switching permission evaluation to it.
   */
  withAttributionForSession(session: Session, source?: BackendSchemaInput): Db {
    const { client, schema } = this.getClientAndSchema(source);
    this.enableBackendSyncIfConfigured(client);
    return this.wrapDb(
      client,
      schema,
      DbAccessContext.forAttribution(
        canonicalAuthorSubject(session.issuer, session.user_id, session.account_id),
        session,
      ),
      true,
    );
  }

  /**
   * Build a session-scoped `Db` for explicitly trusted server-side impersonation.
   * This bypasses public account admission; the backend owns every supplied claim.
   */
  forSession(
    session: Session,
    source?: BackendSchemaInput,
    authenticatedAt = establishedAt(session),
  ): Db {
    // With a server, the core decides what the user reads and writes, over a
    // connection of theirs into a store of theirs. Without one, this runtime
    // is the authority and holds everything.
    if (this.config.serverUrl) {
      if (!this.config.backendSecret) {
        throw new Error(
          "backendSecret required for request/session-scoped sync when serverUrl is configured.",
        );
      }
      const { client, schema } = this.getClientAndSchema(source);
      this.enableBackendSyncIfConfigured(client);
      const own = this.coreSource.forUser(session, authenticatedAt);
      const config = {
        ...this.buildDbConfig(),
        localFirstWaitsMs: DEFAULT_CLIENT_FIRST_LOAD_REMOTE_WAIT_MS,
      };
      own.openUser({
        config,
        schema,
        migrations: this.shippedMigrations(source),
        onAuthFailure: () => {},
      });
      const stated = connectionSession(session);
      return new BackendDb(
        config,
        own,
        undefined,
        schema,
        DbAccessContext.forSession(stated),
        {
          authMode: stated.authMode ?? "external",
          session: withCanonicalUser(stated),
        },
        authenticatedAt,
      );
    }
    const { client, schema } = this.getClientAndSchema(source);
    this.enableBackendSyncIfConfigured(client);
    return this.wrapDb(client, schema, DbAccessContext.forSession(session), true);
  }

  /**
   * Whether work on any `Db` of this context needs the server now: a live
   * subscription, an open transaction, a read at the remote tier, or a
   * write the server hasn't decided yet.
   */
  needsServer(): boolean {
    return this.coreSource.needsServer();
  }

  /** @internal `user`'s sessions so far were ended (see {@link BackendRuntimeSource.stopSharingUser}). */
  userSessionsEnded(user: { issuer: string; subject: string }): void {
    this.coreSource.stopSharingUser(user);
  }

  /** @internal How many users' connections are open now. */
  openUserConnections(): number {
    return this.coreSource.openUserConnections;
  }

  /**
   * Call `listener`, synchronously, whenever work starts on a `Db` of this
   * context that needs the server, before it waits for the connection.
   */
  onServerDemand(listener: () => void): () => void {
    return this.coreSource.onServerDemand(listener);
  }

  /**
   * Flush the underlying runtime if initialized.
   */
  flush(): void {
    this.coreSource.currentRuntime?.flush?.();
  }

  /**
   * Shutdown the context and release runtime resources.
   */
  async shutdown(): Promise<void> {
    await this.coreSource.shutdown();
  }
}

export function createJazzContext(config: BackendContextConfig): JazzContext {
  return new JazzContext(config);
}
