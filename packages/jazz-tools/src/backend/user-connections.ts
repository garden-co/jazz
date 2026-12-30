import { MAX_TIMER_DELAY_MS } from "./session-expiry.js";

/** How a backend client keeps the connections of the users it acts for (`forUser`). */
export interface UserConnectionOptions {
  /**
   * How long a user's connection stays open after its last use, in
   * milliseconds (default 30000). One with a live read, an open transaction
   * or an upload the server hasn't answered is in use, and stays open. It
   * closes sooner once every `Db` that `forUser` returned for it shut down.
   */
  idleMs?: number;
  /**
   * How many users' connections this client keeps open at most (default
   * 256). At the limit, the one unused for longest closes for the next user.
   * Each holds a store in memory and counts toward the connections the
   * server accepts (1,024 in all): lower it when more than a few processes
   * act for users of one app.
   */
  max?: number;
  /**
   * How many of them one user may have at most (default 16). A user has
   * more than one only when `forUser` is called with different claims.
   */
  maxPerUser?: number;
  /**
   * How long a read waits for a connection when every one is in use, in
   * milliseconds (default 5000), before it fails with a
   * {@link UserConnectionLimitError}. Also how long a read waits for the
   * server to answer what the client and its other users wrote before it;
   * then it goes ahead.
   */
  waitMs?: number;
}

export const DEFAULT_USER_CONNECTIONS: Required<UserConnectionOptions> = Object.freeze({
  idleMs: 30_000,
  max: 256,
  maxPerUser: 16,
  waitMs: 5_000,
});

/** @internal */
export function resolveUserConnectionOptions(
  options: UserConnectionOptions = {},
): Required<UserConnectionOptions> {
  const resolved = { ...DEFAULT_USER_CONNECTIONS };
  for (const name of Object.keys(resolved) as (keyof UserConnectionOptions)[]) {
    const value = options[name];
    if (value === undefined) continue;
    const least = name === "max" || name === "maxPerUser" ? 1 : 0;
    if (!Number.isSafeInteger(value) || value < least)
      throw new TypeError(`userConnections.${name} must be a whole number, at least ${least}`);
    resolved[name] = value;
  }
  return resolved;
}

/**
 * Every connection a user's read could have used stayed in use for
 * `userConnections.waitMs`: by live reads, open transactions or pending
 * uploads. `limit` says whose limit was reached, `setting` which option
 * raises it.
 */
export class UserConnectionLimitError extends Error {
  readonly name = "UserConnectionLimitError";
  readonly code = "user_connection_limit";
  readonly setting: "userConnections.max" | "userConnections.maxPerUser";

  constructor(
    readonly limit: "total" | "per-user",
    /** The limit that was reached. */
    readonly max: number,
    waitedMs: number,
  ) {
    const setting = limit === "total" ? "userConnections.max" : "userConnections.maxPerUser";
    super(
      `forUser: ${
        limit === "total"
          ? `all ${max} connections of this backend client`
          : `all ${max} connections this user may have on this backend client`
      } stayed in use for ${waitedMs} ms. End live reads and transactions you no longer need, or raise ${setting}.`,
    );
    this.setting = setting;
  }
}

/** Whether `error` is a `UserConnectionLimitError`, from any copy of jazz-tools. */
export function isUserConnectionLimitError(error: unknown): error is UserConnectionLimitError {
  return (
    error instanceof UserConnectionLimitError ||
    (error instanceof Error &&
      error.name === "UserConnectionLimitError" &&
      (error as { code?: unknown }).code === "user_connection_limit")
  );
}

/** @internal One user's store and connection, as {@link UserConnections} handles it. */
export interface UserConnection {
  /** Whose it is, for the limit per user. */
  readonly user: string;
  /** Whether anything uses its store now, work that waits for a place included. */
  inUse(): boolean;
  /**
   * The work its connection carries now that is hardest to interrupt:
   * uploads and open transactions, then live reads, then one-shot reads.
   */
  carries(): "writes" | "live reads" | "reads" | "nothing";
  /** It may connect now. */
  connect(): void;
  /** Give the place up and keep the store: work that waits goes on once it connects again. */
  disconnect(): Promise<void>;
  /** Close the connection and drop the store. */
  close(): Promise<void>;
}

/** How often to check whether a connection came free, while one is awaited. */
const QUEUE_CHECK_MS = 20;

interface Queued {
  waiters: Set<{ resolve(): void; reject(error: Error): void }>;
  /** Work that waits without a time limit (a write). */
  pinned: boolean;
  readonly since: number;
}

/**
 * @internal The connections of the users one backend client acts for. Each
 * is granted a place before it connects, and holds it until it closed. With
 * no place free, the least recently used one that nothing uses closes;
 * otherwise the next waits its turn. The queue is first come, first served,
 * except that a user at their own limit never holds up another.
 *
 * Reads that overlap without a pause would keep a connection in use for good.
 * So once the first in the queue has waited half of `waitMs`, the least recently used
 * connection that carries only one-shot reads finishes those, hands its place
 * over and queues for its next reads.
 */
export class UserConnections {
  /** Open stores, connected or not, with when each was last in use. */
  private readonly stores = new Map<UserConnection, number>();
  /** Those granted a place. */
  private readonly open = new Set<UserConnection>();
  /** Stores no handle uses any more: each closes once its last work ends. */
  private readonly released = new Set<UserConnection>();
  /** Of the open, the ones that hand their place over once their reads end. */
  private readonly yielding = new Set<UserConnection>();
  /** Closing: a place is free only once the connection is gone. */
  private readonly closing = new Set<UserConnection>();
  private readonly queue = new Map<UserConnection, Queued>();
  private timer?: ReturnType<typeof setTimeout>;
  private stopped = false;
  private draining = false;

  readonly options: Required<UserConnectionOptions>;
  /** Stores being closed. */
  private readonly ending = new Set<Promise<void>>();

  constructor(options: Required<UserConnectionOptions>) {
    // A timer takes a longer delay for none at all.
    this.options = { ...options, waitMs: Math.min(options.waitMs, MAX_TIMER_DELAY_MS) };
  }

  /** Once the stores closing now are closed. */
  async ended(): Promise<void> {
    await Promise.all(this.ending);
  }

  /** How many are open. */
  get size(): number {
    return this.open.size;
  }

  has(connection: UserConnection): boolean {
    return this.open.has(connection);
  }

  /** `connection`'s store is open and in use now: its idle time starts over. */
  touch(connection: UserConnection): void {
    if (this.stopped) return;
    this.released.delete(connection);
    this.stores.set(connection, Date.now());
    if (!this.timer) this.arm();
  }

  /**
   * No handle uses `connection`'s store any more: it closes as soon as its
   * last upload is answered, without waiting `idleMs`.
   */
  release(connection: UserConnection): void {
    if (this.stopped || !this.stores.has(connection)) return;
    this.released.add(connection);
    this.arm();
  }

  /**
   * Let `connection` connect as soon as there is a place, without waiting
   * for it. `keep`: it keeps its turn in the queue until then; otherwise
   * it only takes a place that can be had now.
   */
  request(connection: UserConnection, keep: boolean): void {
    if (this.stopped || this.placed(connection)) return;
    const queued = this.enqueue(connection);
    if (keep) queued.pinned = true;
    this.serve();
    if (!keep) this.leaveIfUnwanted(connection);
  }

  /**
   * Resolves once `connection` may connect: `undefined` when it already may.
   * Rejects with a {@link UserConnectionLimitError} after `waitMs`, or with
   * `signal`'s reason, which takes it out of the queue. `patient`: it waits
   * without a time limit.
   */
  admission(
    connection: UserConnection,
    { signal, patient = false }: { signal?: AbortSignal; patient?: boolean } = {},
  ): Promise<void> | undefined {
    if (this.placed(connection)) return undefined;
    if (this.stopped) return Promise.reject(new Error("The backend client is closed"));
    if (signal?.aborted) return Promise.reject(signal.reason);
    const queued = this.enqueue(connection);
    this.serve();
    if (this.placed(connection)) return undefined;
    return new Promise<void>((resolve, reject) => {
      const { waitMs, max, maxPerUser } = this.options;
      const leave = () => {
        clearTimeout(timer);
        signal?.removeEventListener("abort", aborted);
        queued.waiters.delete(waiter);
        this.leaveIfUnwanted(connection);
      };
      const waiter = {
        resolve: () => {
          leave();
          resolve();
        },
        reject: (error: Error) => {
          leave();
          reject(error);
        },
      };
      const aborted = () => waiter.reject(signal!.reason);
      const expire = () => {
        this.serve();
        if (this.placed(connection)) return;
        const perUser = this.held(connection.user) >= maxPerUser;
        waiter.reject(
          new UserConnectionLimitError(
            perUser ? "per-user" : "total",
            perUser ? maxPerUser : max,
            waitMs,
          ),
        );
      };
      const timer = patient ? undefined : setTimeout(expire, waitMs);
      signal?.addEventListener("abort", aborted, { once: true });
      queued.waiters.add(waiter);
    });
  }

  /** `connection` closed on its own (its context shut down, or the server refused it). */
  forget(connection: UserConnection): void {
    this.open.delete(connection);
    this.yielding.delete(connection);
    this.stores.delete(connection);
    this.released.delete(connection);
    this.queue.delete(connection);
    this.serve();
  }

  /**
   * The client shuts down once every write uploaded: until the returned
   * callback, writes in the queue go before live reads, which no longer
   * keep a place from them.
   */
  drain(): () => void {
    this.draining = true;
    this.serve();
    return () => {
      this.draining = false;
    };
  }

  private placed(connection: UserConnection): boolean {
    return this.open.has(connection) && !this.yielding.has(connection);
  }

  /** Grant no more places, and fail whatever waits for one. */
  stop(error: Error): void {
    this.stopped = true;
    clearTimeout(this.timer);
    this.timer = undefined;
    for (const { waiters } of [...this.queue.values()])
      for (const waiter of [...waiters]) waiter.reject(error);
    this.queue.clear();
  }

  private enqueue(connection: UserConnection): Queued {
    let queued = this.queue.get(connection);
    if (!queued)
      this.queue.set(
        connection,
        (queued = { waiters: new Set(), pinned: false, since: Date.now() }),
      );
    return queued;
  }

  private leaveIfUnwanted(connection: UserConnection): void {
    const queued = this.queue.get(connection);
    if (queued && queued.waiters.size === 0 && !queued.pinned) this.queue.delete(connection);
  }

  /** The places `user` takes, or all of them. */
  private held(user?: string): number {
    let held = 0;
    for (const set of [this.open, this.closing])
      for (const connection of set) if (user === undefined || connection.user === user) held++;
    return held;
  }

  /** Grant what places there are, in turn, and close idle connections for the rest. */
  private serve(): void {
    if (this.stopped) return;
    const { max, maxPerUser, waitMs } = this.options;
    for (const connection of [...this.yielding]) {
      const carries = connection.carries();
      if (carries === "nothing" || (carries === "live reads" && this.draining))
        void this.suspend(connection);
    }
    // Places already coming free for those ahead in the queue.
    let coming = this.closing.size;
    const comingOf = new Map<string, number>();
    for (const { user } of this.closing) comingOf.set(user, (comingOf.get(user) ?? 0) + 1);
    for (const [connection, queued] of [...this.queue]) {
      // Its own place is still being handed over.
      if (this.open.has(connection)) continue;
      const { user } = connection;
      const userFull = this.held(user) >= maxPerUser;
      const full = this.held() >= max;
      if (!userFull && !full) {
        this.queue.delete(connection);
        this.open.add(connection);
        this.stores.set(connection, Date.now());
        for (const waiter of [...queued.waiters]) waiter.resolve();
        connection.connect();
        continue;
      }
      const freed = userFull ? (comingOf.get(user) ?? 0) : coming;
      if (freed > 0) {
        if (userFull) comingOf.set(user, freed - 1);
        coming--;
        continue;
      }
      const idle = this.leastRecentlyUsed(userFull ? user : undefined);
      if (idle) void this.close(idle);
      else {
        const within = userFull ? user : undefined;
        if (this.draining ? queued.pinned : Date.now() - queued.since >= waitMs / 2)
          this.askToYield(within);
      }
    }
    // Nobody waits for their places any more: those handing one over keep it.
    if (this.yielding.size > 0 && [...this.queue.keys()].every((one) => this.open.has(one))) {
      this.yielding.clear();
      for (const [connection, queued] of [...this.queue]) {
        this.queue.delete(connection);
        for (const waiter of [...queued.waiters]) waiter.resolve();
      }
    }
    this.arm();
  }

  /** Have one connection (of `user`) hand its place over, unless one already does. */
  private askToYield(user: string | undefined): void {
    for (const one of this.yielding) if (user === undefined || one.user === user) return;
    let found: UserConnection | undefined;
    let since = Infinity;
    for (const connection of this.open) {
      if (user !== undefined && connection.user !== user) continue;
      const carries = connection.carries();
      if (carries === "writes" || (carries === "live reads" && !this.draining)) continue;
      const used = this.stores.get(connection)!;
      if (used >= since) continue;
      found = connection;
      since = used;
    }
    if (found) this.yielding.add(found);
  }

  private async suspend(connection: UserConnection): Promise<void> {
    this.yielding.delete(connection);
    this.open.delete(connection);
    this.closing.add(connection);
    try {
      await connection.disconnect();
    } catch (error) {
      console.error("Handing over a user's Jazz connection failed", error);
    } finally {
      this.closing.delete(connection);
      this.serve();
    }
  }

  private leastRecentlyUsed(user?: string): UserConnection | undefined {
    let found: UserConnection | undefined;
    let since = Infinity;
    for (const connection of this.open) {
      if (this.yielding.has(connection)) continue;
      const used = this.stores.get(connection)!;
      if (used < since && (user === undefined || connection.user === user) && !connection.inUse()) {
        found = connection;
        since = used;
      }
    }
    return found;
  }

  private async close(connection: UserConnection): Promise<void> {
    this.stores.delete(connection);
    this.released.delete(connection);
    this.yielding.delete(connection);
    if (this.open.delete(connection)) this.closing.add(connection);
    const ending = connection.close().catch((error: unknown) => {
      console.error("Closing a user's idle Jazz connection failed", error);
    });
    this.ending.add(ending);
    try {
      await ending;
    } finally {
      this.ending.delete(ending);
      this.closing.delete(connection);
      this.serve();
    }
  }

  /** Look again while any is open or waiting: often while one waits, or is about to close. */
  private arm(): void {
    clearTimeout(this.timer);
    this.timer = undefined;
    if (this.stopped || (this.stores.size === 0 && this.queue.size === 0)) return;
    const { idleMs } = this.options;
    const delay =
      this.queue.size > 0 || this.released.size > 0
        ? QUEUE_CHECK_MS
        : Math.min(1_000, Math.max(1, Math.ceil(idleMs / 10)));
    this.timer = setTimeout(() => {
      const now = Date.now();
      for (const [connection, used] of [...this.stores])
        if (connection.inUse() || this.queue.has(connection)) this.stores.set(connection, now);
        else if (this.released.has(connection) || now - used >= idleMs) void this.close(connection);
      this.serve();
    }, delay);
    (this.timer as { unref?: () => void }).unref?.();
  }
}
