import {
  heldByAnotherWorker,
  otherWorkerReleased,
} from "../runtime/store-held-by-another-tab-error.js";
import {
  attachSessionCoreConsumer,
  onJazzSessionClientUpgraded,
  type SessionCore,
  type SessionCoreConsumer,
  type SessionCoreSnapshot,
} from "./state.js";
import type { AccountHandle } from "../accounts/state.js";
import { NoKeptDeviceAccountError } from "./no-kept-device-account-error.js";
import { exportLocalFirstSecret } from "../accounts/enrollment.js";
import { createListeners, toError } from "../runtime/util.js";
import {
  localFirstUnavailableOf,
  type LocalFirstUnavailable,
} from "../runtime/local-first-unavailable.js";

export type { LocalFirstUnavailable };

const DEVICE_ISSUER = "urn:jazz:local-first";
const SYSTEM_ISSUER = "urn:jazz:system";

/**
 * Who a Jazz session is signed in as.
 *
 * - A **device account** (`kind: "device"`): an account whose key lives on
 *   this device. It needs no sign-in, works offline, and is how an app lets
 *   people start as guests. Link it to a user your backend signs in with
 *   `linkDeviceAccount()`.
 * - A **backend user** (`kind: "backend"`): the user your backend's
 *   `authenticate` names.
 */
export interface JazzUser {
  /**
   * The Jazz account: what your permissions see as `session.user`, and what
   * a row's owner column holds.
   */
  readonly accountId: string;
  readonly kind: "device" | "backend";
  /**
   * How the account signed in. For a backend user, `subject` is your own
   * user id (`authenticate`'s `userId`) and `issuer` the one Jazz records for
   * your backend's users.
   */
  readonly identity: { readonly issuer: string; readonly subject: string };
  /**
   * The extra claims `authenticate` returned (`session.claims` in
   * permissions), as of this user's sign-in. Empty for a device account.
   */
  readonly claims: Readonly<Record<string, unknown>>;
}

/** @internal The user a session's account handle stands for. */
function userOfAccount(account: AccountHandle | undefined): JazzUser | null {
  const identity = account?.identity;
  if (!account || !identity || identity.issuer === SYSTEM_ISSUER) return null;
  return Object.freeze({
    accountId: account.id,
    kind: identity.issuer === DEVICE_ISSUER ? "device" : "backend",
    identity: Object.freeze({ issuer: identity.issuer, subject: identity.subject }),
    claims: Object.freeze({ ...account.claims }),
  });
}

function clientIsLocalFirst(client: unknown): boolean {
  const db = (client as { db?: { isLocalFirst?(): boolean } } | undefined)?.db;
  return db?.isLocalFirst?.() === true;
}

/** An operation a session is running (`snapshot.pending`). */
export type JazzSessionOperation =
  | "createDeviceAccount"
  | "restoreDeviceAccount"
  | "reopenDeviceAccount"
  | "linkDeviceAccount"
  | "refresh"
  | "signOut"
  | "retry";

const CORE_OPERATION: Record<string, JazzSessionOperation> = {
  createLocalFirst: "createDeviceAccount",
  restoreLocalFirst: "restoreDeviceAccount",
  reopenLocalFirst: "reopenDeviceAccount",
  linkWithBackend: "linkDeviceAccount",
  loginWithBackend: "refresh",
  logout: "signOut",
  retry: "retry",
};

export interface JazzSessionSnapshot<Client> {
  /**
   * - `starting`: opening; nothing to show yet.
   * - `ready`: `client` is usable. `error` may still be set: an operation
   *   failed and left the client as it was (see `recovery`).
   * - `signed-out`: no one is signed in. `error` may say why.
   * - `transitioning`: signing in, out, or switching users.
   * - `error`: no usable client (startup failed, or a sign-in or reopen
   *   failed). `retry()` tries again.
   * - `closed`: `close()` was called.
   */
  readonly status: "starting" | "ready" | "signed-out" | "transitioning" | "error" | "closed";
  /** Who the session is signed in as; null when no one is. */
  readonly user: JazzUser | null;
  /** Only while `status` is `ready`. */
  readonly client?: Client;
  /**
   * Whether `client` reads and writes through a local store, so it works
   * offline: `client.db.isLocalFirst()`, as a field you can subscribe to. A
   * thin client turns local-first in place when the session upgrades it (the
   * same `client` and `db` carry on). False while there is no client.
   */
  readonly localFirst: boolean;
  /**
   * Why `client` runs thin although the session was given a local-first
   * client (`client`): set when loading or opening it failed, for example
   * `{ reason: "wasm-mismatch", message: "local-first unavailable: WASM
   * fingerprint mismatch" }` for a stale or mismatched `.wasm` asset. The
   * client still works, against the server only. Cleared once it upgrades.
   */
  readonly localFirstUnavailable?: LocalFirstUnavailable;
  readonly pending?: JazzSessionOperation;
  readonly error?: Error;
  /**
   * What `retry()` does about `error`: repeat the operation that failed
   * (`action`), or reopen the signed-in account (`session`).
   */
  readonly recovery?: "action" | "session";
}

/**
 * A Jazz session: who is signed in on this device, and the client that reads
 * and writes as them. Your backend decides who is signed in (its
 * `authenticate`); the session follows it.
 */
export interface JazzSession<Client> {
  getSnapshot(): JazzSessionSnapshot<Client>;
  subscribe(listener: () => void): () => void;
  /**
   * The signed-in user's Db: `getSnapshot().client.db`. Throws, naming the
   * status, while there is no usable client (starting, signed out, switching
   * users, failed or closed).
   *
   * The session replaces its Db when someone signs in or out (or switches
   * users): read `session.db` again after those rather than keeping it. A Db
   * kept from before throws `DbReplacedError` (the local-first upgrade keeps
   * the same Db).
   */
  readonly db: Client extends { db: infer TDb } ? TDb : unknown;
  /**
   * Sign in as a new device account: an account whose key lives on this
   * device. It needs no sign-in and works offline. It's how an app lets
   * people start as guests, and a local-first friendly way to sign in at
   * all. Link it to a user your backend signs in later with
   * `linkDeviceAccount()`, or keep its key with `exportDeviceKey()`.
   */
  createDeviceAccount(): Promise<void>;
  /** Sign in as the device account a key from `exportDeviceKey()` names. */
  restoreDeviceAccount(key: string): Promise<void>;
  /**
   * Sign in again as the device account that was signed in last on this
   * device, with its id and its data: signing out keeps a device account's
   * key (except with `clearOnSignOut`, which forgets it and wipes its data).
   * Rejects when the device keeps none.
   */
  reopenDeviceAccount(): Promise<void>;
  /**
   * Keep the signed-in device account and its data when its user signs up:
   * after your own sign-up, your backend links this device account to the
   * user it now names, and the session continues as that user.
   */
  linkDeviceAccount(): Promise<void>;
  /**
   * Your auth changed: call this after your own sign-in, sign-out or account
   * switch. Jazz asks your backend who is signed in now (its `authenticate`
   * decides, from your session cookie or bearer) and follows its answer.
   * If your backend can't be asked (offline, or its `authenticate` failed),
   * it rejects and the snapshot shows the failure too: a usable client stays
   * `ready`, with `error` set and `recovery: "action"` (`retry()` asks again).
   */
  refresh(): Promise<void>;
  /**
   * The signed-in device account's key, to restore it elsewhere with
   * `restoreDeviceAccount(key)`. Anyone holding it is that account: keep it
   * secret. While signed out, the key of the device account
   * `reopenDeviceAccount()` would reopen. Throws when signed in as someone
   * else, or when signed out and the device keeps no device account.
   */
  exportDeviceKey(): string;
  /**
   * Sign out of Jazz (your own auth's sign-out is separate). Waits for the
   * account's writes to upload; when they can't yet (offline), it rejects
   * and the session stays signed in here, so you can call it again. The
   * device already counts the account as signed out: a reload opens no
   * one, and the next sign-in gets an account of its own. The account's key
   * and unsynced writes stay on the device until it signs in again.
   */
  signOut(): Promise<void>;
  /** Try again after an error: see `snapshot.recovery`. Restarts a failed startup. */
  retry(): Promise<void>;
  /** Shut the client down; the session can't be used after. */
  close(): Promise<void>;
}

type RefreshingCore = { reauthenticate?(): Promise<void> };

interface SessionInternals<Client> {
  start(): Promise<void>;
  attachConsumer(name?: string): {
    acknowledge(snapshot: JazzSessionSnapshot<Client>): void;
    release(): void;
  };
}
const internals = new WeakMap<object, SessionInternals<unknown>>();

/** @internal Start a session made by `ownJazzSession` with `start: false`. */
export function startJazzSession(session: JazzSession<unknown>): Promise<void> {
  const own = internals.get(session);
  if (!own) return Promise.reject(new Error("Unknown Jazz session"));
  return own.start();
}

/**
 * @internal A framework view's lease on a session: acknowledge each snapshot
 * once the view has detached the subscriptions of the one before.
 */
export function attachJazzSessionConsumer<Client>(
  session: JazzSession<Client>,
  /** Names the view in the warning when it misses a transition's deadline. */
  name?: string,
): ReturnType<SessionInternals<Client>["attachConsumer"]> {
  const own = internals.get(session);
  if (!own) throw new Error("Unknown Jazz session");
  return (own as SessionInternals<Client>).attachConsumer(name);
}

/**
 * @internal Own a session over a host's session core: it exists at once
 * (`starting`), and startup failures and retries are part of its state.
 */
export function ownJazzSession<Config, Client>(
  hostConfig: Config,
  factory: (config: Config) => Promise<SessionCore<Client>>,
  options: { start?: boolean } = {},
): JazzSession<Client> {
  let core: SessionCore<Client> | undefined;
  let unsubscribeCore: (() => void) | undefined;
  let pending: Promise<void> | undefined;
  let closing: Promise<void> | undefined;
  let closed = false;
  let failure: Error | undefined;
  let manualRetry: (() => Promise<void>) | undefined;
  // The core as a failed refresh left it. Its failure (and its retry, which
  // asks the backend again) stands until the core moves on.
  let refreshFailedAt: SessionCoreSnapshot<Client> | undefined;
  let actionGeneration = 0;
  let manualActionPending = false;
  let pendingSignOuts = 0;
  let retrying: Promise<void> | undefined;
  let lastAccount: AccountHandle | undefined;
  let snapshot: JazzSessionSnapshot<Client> = Object.freeze({
    status: "starting",
    user: null,
    localFirst: false,
  });
  const versions = new WeakMap<object, SessionCoreSnapshot<Client>>();
  const listeners = createListeners("Jazz session observer failed");
  const consumers = new Set<{ name?: string; lease?: SessionCoreConsumer<Client> }>();

  function publish(force = false) {
    if (closed && !force) return;
    const current = core?.getSnapshot();
    if (refreshFailedAt && current !== refreshFailedAt) {
      refreshFailedAt = undefined;
      failure = undefined;
      if (manualRetry === session.refresh) manualRetry = undefined;
    }
    const error = failure ?? current?.error;
    const usable = current?.status === "ready" && current.client !== undefined;
    const status: JazzSessionSnapshot<Client>["status"] =
      closed || current?.status === "closed"
        ? "closed"
        : !current
          ? error
            ? "error"
            : "starting"
          : usable
            ? "ready"
            : current.status === "signed-out"
              ? "signed-out"
              : current.status === "error" || (error && current.status !== "transitioning")
                ? "error"
                : "transitioning";
    const recovery: JazzSessionSnapshot<Client>["recovery"] = error
      ? (current?.recovery ??
        (current && (current.status === "ready" || current.status === "signed-out")
          ? "action"
          : "session"))
      : undefined;
    const account = current?.account;
    const localFirst = status === "ready" && clientIsLocalFirst(current?.client);
    const localFirstUnavailable =
      status === "ready" && !localFirst ? localFirstUnavailableOf(current?.client) : undefined;
    const next: JazzSessionSnapshot<Client> = {
      status,
      user:
        account === lastAccount && snapshot.user !== undefined
          ? snapshot.user
          : userOfAccount(account),
      ...(status === "ready" ? { client: current?.client } : {}),
      localFirst,
      ...(localFirstUnavailable ? { localFirstUnavailable } : {}),
      ...(current?.pending ? { pending: CORE_OPERATION[current.pending] } : {}),
      ...(error ? { error } : {}),
      ...(recovery ? { recovery } : {}),
    };
    lastAccount = account;
    if (
      snapshot.status === next.status &&
      snapshot.client === next.client &&
      snapshot.user === next.user &&
      snapshot.localFirst === next.localFirst &&
      snapshot.localFirstUnavailable === next.localFirstUnavailable &&
      snapshot.pending === next.pending &&
      snapshot.error === next.error &&
      snapshot.recovery === next.recovery &&
      (!current || versions.get(snapshot) === current)
    )
      return;
    snapshot = Object.freeze(next);
    if (current) versions.set(snapshot, current);
    listeners.notify();
    if (status === "error") void rejoin(snapshot);
  }

  /**
   * A tab of another deployment held the store when this session started:
   * start again once it lets go, unless something else happened meanwhile.
   * Where a retry would repeat what the user asked for, that is theirs to do.
   */
  async function rejoin({ error: held, recovery }: JazzSessionSnapshot<Client>) {
    if (!heldByAnotherWorker(held) || recovery === "action") return;
    const changed = () => closed || snapshot.error !== held;
    if ((await otherWorkerReleased(held, changed)) && !changed())
      await session.retry().catch(() => {});
  }

  const requireCore = () => {
    if (closed) throw new Error("Jazz session is closed");
    if (!core) throw new Error("Jazz session is starting; retry initialization first");
    return core;
  };

  /** Run one of the core's sign-in operations, serialized and retryable. */
  const action =
    <Args extends unknown[]>(
      run: (current: SessionCore<Client>, ...args: Args) => Promise<void>,
    ): ((...args: Args) => Promise<void>) =>
    async (...args: Args) => {
      if (!core && pending) await pending;
      const current = requireCore();
      if (manualActionPending || pendingSignOuts)
        throw new Error("A Jazz session operation is already pending");
      const generation = ++actionGeneration;
      const invoke = async () => {
        if (closed || generation !== actionGeneration)
          throw new Error("Jazz session operation was superseded");
        if (manualActionPending || pendingSignOuts)
          throw new Error("A Jazz session operation is already pending");
        manualActionPending = true;
        manualRetry = undefined;
        failure = undefined;
        try {
          await run(current, ...args);
          if (generation === actionGeneration) manualRetry = undefined;
        } catch (cause) {
          const failed = current.getSnapshot();
          if (
            generation === actionGeneration &&
            failed.error &&
            (failed.recovery === "action" ||
              failed.status === "ready" ||
              failed.status === "signed-out")
          )
            manualRetry = invoke;
          throw cause;
        } finally {
          manualActionPending = false;
          publish();
        }
      };
      return invoke();
    };

  const start = () => {
    if (closed) return Promise.reject(new Error("Jazz session is closed"));
    if (pending) return pending;
    if (core) return Promise.resolve();
    failure = undefined;
    publish();
    const task = Promise.resolve()
      .then(() => factory(hostConfig))
      .then(async (created) => {
        if (closed) {
          await created.close();
          return;
        }
        core = created;
        for (const consumer of consumers)
          consumer.lease = attachSessionCoreConsumer(created, consumer.name);
        const stopCore = created.subscribe(() => publish(closed));
        const stopUpgrades = onJazzSessionClientUpgraded(created, () => publish(closed));
        unsubscribeCore = () => {
          stopCore();
          stopUpgrades();
        };
        publish();
      })
      .catch((cause) => {
        // Settled before the failure shows: a retry() its observers call
        // starts again instead of joining this failed attempt.
        if (pending === task) pending = undefined;
        failure = toError(cause);
        publish();
        throw cause;
      })
      .finally(() => {
        if (pending === task) pending = undefined;
      });
    pending = task;
    return task;
  };

  const session: JazzSession<Client> = {
    get db() {
      const current = snapshot;
      const client = current.client as { db?: unknown } | undefined;
      if (current.status !== "ready" || !client?.db)
        throw new Error(
          `session.db: there is no Db while the session is ${current.status}` +
            (current.status === "signed-out"
              ? ": sign in first (createDeviceAccount(), or your backend's user)"
              : current.status === "starting" || current.status === "transitioning"
                ? ': wait for status "ready" (subscribe to the session)'
                : current.error
                  ? ` (${current.error.message})`
                  : ""),
        );
      return client.db as JazzSession<Client>["db"];
    },
    getSnapshot: () => snapshot,
    subscribe: listeners.subscribe,
    createDeviceAccount: action((current) => current.createLocalFirst()),
    restoreDeviceAccount: action((current, key: string) => current.restoreLocalFirst(key)),
    reopenDeviceAccount: action((current) => current.reopenLocalFirst()),
    linkDeviceAccount: action((current) => current.linkWithBackend()),
    async refresh() {
      failure = undefined;
      refreshFailedAt = undefined;
      if (manualRetry === session.refresh) manualRetry = undefined;
      try {
        // Asked while starting: follow the backend once the session exists.
        if (!core && pending) await pending;
        const current = requireCore() as SessionCore<Client> & RefreshingCore;
        if (current.reauthenticate) await current.reauthenticate();
        else await current.loginWithBackend();
      } catch (cause) {
        const after = core?.getSnapshot();
        // The session shows the failure (or the core's own), and retrying
        // asks the backend again rather than reopening the old account. A
        // ready client stays ready (the backend couldn't be asked, so nothing
        // says its user changed), with the error and `recovery: "action"`.
        failure = after?.error ? undefined : toError(cause);
        if (after) {
          manualRetry = session.refresh;
          refreshFailedAt = after;
        }
        throw cause;
      } finally {
        publish();
      }
    },
    exportDeviceKey() {
      const account = core?.getSnapshot().account;
      if (!account) {
        const kept = core?.keptLocalFirstKey();
        if (!kept) throw new NoKeptDeviceAccountError("exportDeviceKey()");
        return kept;
      }
      if (account.identity.issuer !== DEVICE_ISSUER)
        throw new Error("exportDeviceKey(): this session isn't signed in as a device account");
      return exportLocalFirstSecret(account);
    },
    async signOut() {
      if (!core && pending) await pending;
      const current = requireCore();
      ++pendingSignOuts;
      const generation = ++actionGeneration;
      manualRetry = undefined;
      failure = undefined;
      try {
        await current.logout();
        if (generation === actionGeneration) manualRetry = undefined;
      } catch (cause) {
        if (generation === actionGeneration) {
          manualRetry = session.signOut;
          failure = toError(cause);
        }
        throw cause;
      } finally {
        --pendingSignOuts;
        publish();
      }
    },
    retry() {
      if (closed) return Promise.reject(new Error("Jazz session is closed"));
      if (!core) return start();
      if (retrying) return retrying;
      const current = core;
      const generation = actionGeneration;
      failure = undefined;
      const task = Promise.resolve()
        .then(async () => {
          if (closed || generation !== actionGeneration) return;
          try {
            if (manualRetry && (snapshot.recovery === "action" || manualRetry === session.refresh))
              await manualRetry();
            else {
              await current.retry();
              manualRetry = undefined;
            }
          } catch (cause) {
            if (generation === actionGeneration) failure = toError(cause);
            throw cause;
          } finally {
            publish();
          }
        })
        .finally(() => {
          if (retrying === task) retrying = undefined;
        });
      retrying = task;
      return task;
    },
    close() {
      if (closing) return closing;
      closed = true;
      ++actionGeneration;
      manualRetry = undefined;
      publish(true);
      closing = (async () => {
        try {
          await pending?.catch(() => {});
          await core?.close();
        } catch (cause) {
          failure = toError(cause);
          publish(true);
          throw cause;
        } finally {
          unsubscribeCore?.();
          for (const consumer of consumers) consumer.lease?.release();
          consumers.clear();
          listeners.clear();
        }
      })();
      return closing;
    },
  };

  internals.set(session, {
    start,
    attachConsumer(name?: string) {
      if (closed) throw new Error("Jazz session is closed");
      const consumer = { name, lease: core ? attachSessionCoreConsumer(core, name) : undefined };
      consumers.add(consumer);
      return {
        acknowledge(value: JazzSessionSnapshot<Client>) {
          const raw = versions.get(value);
          if (raw) consumer.lease?.acknowledge(raw);
        },
        release() {
          consumer.lease?.release();
          consumers.delete(consumer);
        },
      };
    },
  } as SessionInternals<unknown>);

  if (options.start !== false) void start().catch(() => {});
  return session;
}

/**
 * @internal The public `createJazzClient` of a host: own a session over its
 * core, and resolve once it started (rejecting, and closing it, if startup
 * failed).
 */
export async function createStartedJazzSession<Config, Client>(
  config: Config,
  factory: (config: Config) => Promise<SessionCore<Client>>,
): Promise<JazzSession<Client>> {
  const session = ownJazzSession(config, factory, { start: false });
  try {
    await startJazzSession(session as JazzSession<unknown>);
  } catch (error) {
    await session.close().catch(() => {});
    throw error;
  }
  return session;
}

/** @internal `initial` as the session core takes it, refusing a removed value by name. */
export function coreInitial(initial: unknown): "local-first" | "signed-out" | undefined {
  if (initial === undefined || initial === "signed-out") return initial;
  if (initial === "device") return "local-first";
  if (initial === "local-first")
    throw new Error('initial: "local-first" is now initial: "device" (a device account)');
  throw new Error(`Unknown initial ${JSON.stringify(initial)}; expected "device" or "signed-out"`);
}

/**
 * What a provider's `error` view receives, in every framework, while the
 * session has no usable client (`status: "error"`).
 */
export interface JazzSessionErrorViewProps {
  /** Why there is no usable client. */
  readonly error: Error;
  /**
   * What `retry()` does: repeat the operation that failed (`action`), or
   * reopen the signed-in account (`session`).
   */
  readonly recovery: "action" | "session";
  /**
   * Try again. Never rejects: if it fails again, the error view shows the new
   * failure, so `onClick={retry}` is safe.
   */
  retry(): Promise<void>;
}

/** @internal The error view's props for a session snapshot in `status: "error"`. */
export function jazzSessionErrorViewProps(
  session: Pick<JazzSession<unknown>, "retry">,
  snapshot: Pick<JazzSessionSnapshot<unknown>, "error" | "recovery">,
): JazzSessionErrorViewProps {
  return {
    error: snapshot.error ?? new Error("Jazz could not start"),
    recovery: snapshot.recovery ?? "session",
    retry: () => session.retry().catch(() => {}),
  };
}

/**
 * @internal A session's operations, bound and without its state, for the
 * framework hooks (never a spread: `db` is a getter that throws while there
 * is no client).
 */
export function jazzSessionActions<Client>(
  session: JazzSession<Client>,
): Omit<JazzSession<Client>, "getSnapshot" | "subscribe" | "db"> {
  return {
    createDeviceAccount: session.createDeviceAccount,
    restoreDeviceAccount: session.restoreDeviceAccount,
    reopenDeviceAccount: session.reopenDeviceAccount,
    linkDeviceAccount: session.linkDeviceAccount,
    refresh: session.refresh,
    exportDeviceKey: session.exportDeviceKey,
    signOut: session.signOut,
    retry: session.retry,
    close: session.close,
  };
}

/**
 * @internal The user a client opened outside a session (`<JazzClientProvider
 * client>`) reads as, from its permission session (`client.session`). Null
 * for an anonymous or internal reader.
 */
function userOfPublicSession(session: PublicSessionLike | null | undefined): JazzUser | null {
  if (!session?.user || session.authMode === "anonymous") return null;
  const issuer = session.identity?.issuer;
  if (!issuer || issuer === SYSTEM_ISSUER) return null;
  return Object.freeze({
    accountId: session.user,
    kind: issuer === DEVICE_ISSUER ? "device" : "backend",
    identity: Object.freeze({ issuer, subject: session.identity.subject }),
    claims: Object.freeze({ ...session.claims }),
  });
}

type PublicSessionLike = {
  user: string | null;
  identity: { issuer: string; subject: string };
  claims?: Readonly<Record<string, unknown>>;
  authMode?: string;
};

const CLIENT_ONLY_SESSION =
  "This client was opened outside a Jazz session (<JazzClientProvider client>), " +
  "so it has no session operations: use <JazzProvider config> (or session) to sign users in and out";

/** @internal The snapshot `useJazzSession()` reads under `<JazzClientProvider client>`. */
export function clientOnlySnapshot<Client>(
  client: Client,
  session: PublicSessionLike | null | undefined = (
    client as { session?: PublicSessionLike | null } | undefined
  )?.session,
): JazzSessionSnapshot<Client> {
  return Object.freeze({
    status: "ready",
    user: userOfPublicSession(session),
    client,
    localFirst: clientIsLocalFirst(client),
  });
}

/**
 * @internal The operations `useJazzSession()` has under `<JazzClientProvider
 * client>`: there is no session to sign in or out, so each one refuses,
 * naming why.
 */
export function clientOnlySessionActions<Client>(): Omit<
  JazzSession<Client>,
  "getSnapshot" | "subscribe" | "db"
> {
  const refuse = async (): Promise<never> => {
    throw new Error(CLIENT_ONLY_SESSION);
  };
  return Object.freeze({
    createDeviceAccount: refuse,
    restoreDeviceAccount: refuse,
    reopenDeviceAccount: refuse,
    linkDeviceAccount: refuse,
    refresh: refuse,
    exportDeviceKey: () => {
      throw new Error(CLIENT_ONLY_SESSION);
    },
    signOut: refuse,
    retry: refuse,
    close: refuse,
  });
}

/**
 * @internal Session options that alpha.60 took and the session no longer
 * does. Refused by name: left in, they would reach the client config and be
 * ignored, quietly changing what the app asked for (an app that turned guest
 * linking off on shared devices would link again).
 */
export function refuseRemovedSessionOptions(config: object): void {
  const given = config as Record<string, unknown>;
  if ("linkGuestOnSignUp" in given)
    throw new Error(
      "createJazzClient: linkGuestOnSignUp is now linkDeviceAccountOnSignUp (guests are device accounts)",
    );
  if ("account" in given)
    throw new Error(
      'createJazzClient takes no account: the session signs in itself (initial: "device", createDeviceAccount(), or your backend\'s user). For a client you opened yourself, use <JazzClientProvider client>.',
    );
}
