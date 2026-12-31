import type { SignedOutDecision } from "./backend-watch.js";
import type { AccountHandle } from "../accounts/state.js";
import {
  clientRegistryUrl,
  createAccountManagerWithMinter,
  watchStoredSelection,
  type AccountManagerConfig,
} from "../accounts/account-manager-core.js";
import { attachSubscriptionStore, getSubscriptionStore } from "../subscription-store-internal.js";
import type { ShutdownOptions } from "../runtime/db.js";
import { bearerFetch } from "../runtime/credentialed-transport.js";
import { sessionRefreshLockName } from "../runtime/native-runtime/session-renewal-wire.js";
import {
  createRegisteredJazzClient,
  type CreateAccountDb,
  type JazzClient,
} from "../web/registered-jazz-client.js";
import type { OpenJazzClientConfig } from "../web/create-jazz-client.js";
import {
  createClient as createThinDb,
  mintLocalFirstTokenInJs,
  prefetchThinQueries,
  handOffThinWrites,
} from "../thin/index.js";
import {
  isThinDb,
  setLocalFirstUpgrader,
  type LocalFirstLoader,
  type LocalFirstModule,
} from "../runtime/local-first-upgrade.js";
import {
  createJazzSessionOwner,
  notifyJazzSessionClientChanged,
  replaceJazzSessionClient,
} from "./state.js";
import {
  clearLocalFirstUnavailable,
  describeLocalFirstFailure,
  localFirstUnavailableOf,
  localFirstUnavailableWarning,
  markLocalFirstUnavailable,
} from "../runtime/local-first-unavailable.js";
import {
  coreInitial,
  createStartedJazzSession,
  ownJazzSession,
  type JazzSession,
} from "./jazz-session.js";
import {
  heldByAnotherWorker,
  otherWorkerReleased,
  startOnceReleased,
  waitForTabsToo,
} from "../runtime/store-held-by-another-tab-error.js";
import { clientScope, DEFAULT_SERVER_URL, refuseClientAppId } from "../runtime/client-scope.js";
import { browserBackendWatchEvents } from "./backend-watch.js";
import {
  backendAnswered,
  firstBackendAnswer,
  followUser,
  signedInIdentity,
  type UserFollowingSession,
} from "./follow-user.js";
import {
  holdReplicaStore,
  replicaStoreInUse,
  replicaLedger,
  replicaLifecycle,
  type ReplicaLifecycle,
} from "./replica-ledger.js";
import { refuseInvalidSessionConfig } from "./config-options.js";
import { warnWindowJazzConflict } from "../runtime/page-handle.js";
import {
  accountForgotten,
  deviceFoundingApp,
  storedKeepsDeviceAccount,
} from "../accounts/persistence.js";
import { declaresEncryption } from "../encryption/plain-schema.js";
import { rememberBackendUser } from "../accounts/enrollment.js";
import { deviceAccountStoreMissing } from "../accounts/process-store.js";
import { setNewerBuildHandler, type NewerBuildHandler } from "../runtime/newer-build-reload.js";

export type { LocalFirstLoader };

export type JazzClientConfig = Omit<OpenJazzClientConfig, "account" | "serverUrl" | "appId"> &
  Omit<AccountManagerConfig, "appId"> & {
    /**
     * Not for a client: the app id belongs to your backend's store
     * (`remote({ appId })`, or the id a store keeps). A client is scoped by its
     * `serverUrl`; use `scope` to keep guests' device accounts created under an
     * app id.
     */
    appId?: never;
    /**
     * Your app's Jazz endpoint: by default `"/jazz"`, where `createJazz` is
     * mounted in your own backend. `null` keeps Jazz on this device only: no
     * server, no sign-in, one device account per browser profile. That needs
     * the local-first client (`client`).
     */
    serverUrl?: string | null;
    /**
     * Who the app starts as before your backend names a user: signed out
     * (the default, also `"signed-out"`), or a `"device"` account: an
     * account whose key lives on this device, which is how you let people
     * start as guests, and which can later link to your backend's user
     * (`linkDeviceAccount()`). Your backend must accept device accounts
     * (`acceptDeviceAccounts`). A device account works offline once its
     * client is the local-first one (`client`).
     */
    initial?: "device" | "signed-out";
    /**
     * When a device account is on this device and the user who signs in has
     * no Jazz account yet (they just signed up, or they are an existing user
     * signing in to Jazz for the first time), link the device account to
     * them: the account and everything it wrote become theirs. On by
     * default. Turn it off on shared devices, where the device account may be
     * someone else's guest: the session then leaves it as it is, and your
     * app decides after its own sign-in, with `linkDeviceAccount()` (its data
     * becomes the user's) or `refresh()` (an account of the user's own; the
     * device account stays on this device).
     */
    linkDeviceAccountOnSignUp?: boolean;
    /**
     * Called when your backend says no one is signed in any more (confirmed
     * by a second answer a moment later), before the session signs the
     * user out. Return `"keep"` to stay signed in for now (your app refreshed
     * its session itself, or redirects to sign-in first): the session asks
     * your backend again on the next focus, refusal or `refresh()`.
     * Return `"sign-out"` (or nothing) to sign out. A hook that throws signs
     * out.
     */
    onSignedOut?: () => SignedOutDecision | void | Promise<SignedOutDecision | void>;
    /**
     * Called when a tab of a newer build of your app (a deploy changed the
     * schema) wants this browser's local store, which serves one build at a
     * time. This tab has already made its writes durable and stopped taking
     * new ones (they fail until it reloads); call `reload()` to load the
     * newer build, for example after telling the user "a new version is
     * available". Without it, the tab reloads at once.
     */
    onNewerBuild?: NewerBuildHandler;
    /**
     * On sign-out (or a switch to another user), wipe the account's local
     * storage instead of keeping it for that user's next sign-in, and, in an
     * app with end-to-end encryption, its keys in the private store. For
     * shared devices. Jazz first waits up to 5 seconds for pending writes to upload;
     * writes still unsynced then are lost. A sign-out the page doesn't see
     * (on your server, or another user signing in, before a reload) is
     * wiped on the next page load, once your backend names someone else or
     * no one.
     */
    clearOnSignOut?: boolean;
    /**
     * Load the local-first client, for example
     * `() => import("jazz-tools/local-first")`. Without it the app runs on the
     * thin client: the server evaluates every query and runs every write, and
     * no WASM, worker or local storage loads. With it, the app starts thin and
     * upgrades to local-first in the background once the page has loaded; a
     * browser that upgraded this account before opens local-first straight
     * away, so it works offline.
     *
     * The thin client holds no keys. In an app with end-to-end encryption,
     * an operation that touches an encrypted column waits (up to 30 seconds)
     * for the local-first client and starts loading it; without this loader
     * it fails with `EncryptionNeedsLocalFirstError`. A transaction callback
     * that touches one may run twice before the local-first client has
     * loaded, so keep its side effects outside it.
     */
    client?: LocalFirstLoader;
    /**
     * When the local-first client (`client`) opens:
     * - `"background"` (the default): start thin and upgrade once the page
     *   has loaded, unless this account upgraded in this browser before.
     *   The first paint needs no WASM. While a tab of another deployment
     *   holds the local store, the session runs thin, and upgrades once that
     *   tab lets go.
     * - `"now"`: open the local-first client straight away, for every
     *   account. For apps that must work offline from the first render, or
     *   that need encrypted columns from the first operation.
     *   If the local-first client can't load, the session fails (`retry()`
     *   tries again) rather than running thin. It also fails, with a
     *   `StoreHeldByAnotherTabError`, when a tab of another deployment holds
     *   the local store for more than a few seconds.
     *
     * Needs `client`: `"now"` without it is refused.
     */
    localFirst?: "now" | "background";
  };

/**
 * Every option `createJazzClient` takes in a browser, checked against the
 * config type both ways (`appId` and `backendSecret` are refused by type, and
 * `appId` by name too).
 */
const BROWSER_SESSION_OPTIONS = {
  serverUrl: true,
  initial: true,
  linkDeviceAccountOnSignUp: true,
  onSignedOut: true,
  onNewerBuild: true,
  clearOnSignOut: true,
  client: true,
  localFirst: true,
  scope: true,
  driver: true,
  env: true,
  runtimeSources: true,
  dbName: true,
  initialSyncFlushEvery: true,
  logLevel: true,
  telemetryCollectorUrl: true,
  devMode: true,
  slowQueryThresholdMs: true,
  subscriptionBacklogRows: true,
  store: true,
  fetch: true,
  bearer: true,
  encryption: true,
} as const satisfies Record<Exclude<keyof JazzClientConfig, "appId" | "backendSecret">, true>;

/** @internal A browser session's core, which follows your auth's signed-in user. */
export type BrowserJazzSession = UserFollowingSession<JazzClient>;

/**
 * A client keeps its options as configuration (`db.getConfig()` clones them),
 * so one that holds a function or class could only fail later, in whatever
 * first reads the config (a sign-in). No client option takes one: name it now.
 */
function refuseUnkeptOptions(clientConfig: Record<string, unknown>): void {
  for (const [key, value] of Object.entries(clientConfig)) {
    // The encryption option carries the app's own store: a live handle the
    // client uses and does not keep as configuration.
    if (key === "encryption") continue;
    let kept = value;
    if (key === "runtimeSources" && value && typeof value === "object") {
      // Live handles the Db leaves out of its config.
      const {
        browserWorkerPort: _port,
        browserWorkerSession: _session,
        ...sources
      } = value as Record<string, unknown>;
      kept = sources;
    }
    try {
      structuredClone(kept);
    } catch {
      throw new TypeError(
        `createJazzClient has no option "${key}" that takes a function or class` +
          (key === "WebSocket"
            ? ": the client uses the platform's own WebSocket (Node has one from 22)"
            : ""),
      );
    }
  }
}

/**
 * Open a Jazz session in this browser: who is signed in, and the client that
 * reads and writes as them. Resolves once it started; rejects if it can't.
 * Your backend decides who is signed in; call `session.refresh()` after your
 * own sign-in or sign-out.
 */
export function createJazzClient(config: JazzClientConfig): Promise<JazzSession<JazzClient>> {
  return createStartedJazzSession(config, openBrowserSessionCore);
}

/**
 * Open a Jazz session in this browser and return it at once, while it starts
 * (`status: "starting"`), for apps that render without a framework provider:
 * show a loading screen from `getSnapshot()` and `subscribe()`, then the app
 * once it is `ready` (or `signed-out`). A startup that fails leaves the session
 * in `error` with the cause in `snapshot.error`; `retry()` starts it again.
 * Unlike `createJazzClient`, a failed start doesn't close the session: call
 * `close()` when the app is done with it. Pass it to `<JazzProvider session>`
 * to render it in a framework.
 */
export function startJazzClient(config: JazzClientConfig): JazzSession<JazzClient> {
  return ownJazzSession(config, openBrowserSessionCore);
}

/** @internal The session core `createJazzClient`, `startJazzClient` and `<JazzProvider>` own. */
export async function openBrowserSessionCore(
  config: JazzClientConfig,
): Promise<BrowserJazzSession> {
  if (config && typeof config === "object") refuseClientAppId(config);
  refuseInvalidSessionConfig(config, BROWSER_SESSION_OPTIONS);
  // `window.__jazz` is Jazz's page handle: an app's own global there is left
  // alone (Jazz goes without the handle), and said so now rather than at the
  // upgrade to local-first.
  const page = (globalThis as { window?: Window }).window;
  if (page && typeof page.document !== "undefined") warnWindowJazzConflict(page);
  const deviceOnly = config.serverUrl === null;
  const {
    initial,
    clearOnSignOut,
    linkDeviceAccountOnSignUp,
    onSignedOut,
    onNewerBuild,
    client: loadLocalFirst,
    localFirst,
    // The account manager's own: neither is client configuration, and a Db
    // keeps only cloneable data (db.getConfig()).
    store: _store,
    fetch: _fetch,
    bearer,
    serverUrl = DEFAULT_SERVER_URL,
    ...rest
  } = config;
  const clientConfig = serverUrl === null ? rest : { ...rest, serverUrl };
  refuseUnkeptOptions(clientConfig);
  if (deviceOnly) {
    if (!loadLocalFirst) {
      throw new Error(
        'serverUrl: null keeps Jazz on this device, which needs the local-first client: pass client: () => import("jazz-tools/local-first")',
      );
    }
    if (coreInitial(initial) === "signed-out") {
      throw new Error(
        'serverUrl: null has no backend to sign in through, so it always opens this device\'s device account: leave out initial or set it to "device"',
      );
    }
  } else {
    refuseLocalFirstTiming(localFirst, loadLocalFirst);
  }
  setNewerBuildHandler(onNewerBuild);
  const accounts = await createAccountManagerWithMinter(
    { ...config, serverUrl },
    mintLocalFirstTokenInJs,
    {
      // A shared device: never reopen the last user before the backend answers.
      rememberBackendUser: !clearOnSignOut,
      // An app that encrypts founds its first device account under the app id
      // its backend names (its encryption domain), so it waits to be online once.
      encrypts: !!rest.encryption && declaresEncryption(rest.encryption.app),
      publishesKeys: true,
    },
  );
  const registry = clientRegistryUrl({ ...config, serverUrl });
  const upgrades = localFirstMemory(registry);
  const persistentReplica = config.driver?.type !== "memory";
  const keepsDataOnDevice = persistentReplica || !!clientConfig.encryption;
  const wipesOnSignOut = !!clearOnSignOut && keepsDataOnDevice;
  // Accounts this page is opening a local-first client for.
  const opening = new Set<string>();
  /** Delete `account`'s store through its worker, without opening it. */
  const deleteStore = async (account: string) => {
    if (persistentReplica) {
      // `jazz-tools/local-first` brings it in the app's own chunk; a loader
      // that gives only `createClient` gets it loaded here.
      const deleteLocalFirstStore =
        (await loadLocalFirst!()).deleteLocalFirstStore ??
        (await import("../runtime/delete-local-first-store.js")).deleteLocalFirstStore;
      const outcome = await deleteLocalFirstStore({
        ...clientConfig,
        accountId: account,
        accountRegistryAuthority: registry,
      });
      if (outcome === "held") return outcome;
    }
    // The account's encryption keys go with its data: on a shared device the
    // next user, or any script on the origin, could otherwise still use them.
    // Only once the store is gone: a tab that still holds it keeps its keys.
    if (clientConfig.encryption) {
      const { wipeEncryptionKeys } = await import("../encryption/wipe-keys.js");
      // Under the domain the account's keys are kept in: the app id its
      // device account was founded under (or a backend user's, learned the
      // same way), else the client scope. Both, as an account id is unique.
      const founding = deviceFoundingApp(accounts);
      for (const appId of new Set([clientScope(clientConfig), ...(founding ? [founding] : [])])) {
        await wipeEncryptionKeys({
          store: clientConfig.encryption.store,
          appId,
          environment: clientConfig.env ?? "dev",
          accountId: account,
        });
      }
    }
    return "deleted" as const;
  };
  // The lifecycle of this device's per-account stores (see `replicaLifecycle`).
  const replicas = wipesOnSignOut && loadLocalFirst ? openReplicaLifecycle() : undefined;
  function openReplicaLifecycle() {
    const fetcher = bearer ? bearerFetch(bearer, config.fetch) : config.fetch;
    return replicaLifecycle({
      registry,
      ledger: replicaLedger(registry),
      stopped: () => session?.getSnapshot().status === "closed",
      heldHere: (account) => {
        if (opening.has(account)) return true;
        const snapshot = session?.getSnapshot();
        return snapshot?.status !== "closed" && snapshot?.account?.id === account;
      },
      deleteStore,
      backendUser: async () => {
        if (deviceOnly) return null;
        const user = await signedInIdentity(registry, fetcher);
        return user ? { issuer: user.issuer, subject: user.subject } : null;
      },
      deviceKeyKept: (account) => storedKeepsDeviceAccount(accounts, account),
    });
  }
  /**
   * Open `account`'s local-first client, held open against every tab's
   * wipe, and (with clearOnSignOut) recorded in the ledger so a later page
   * wipes what a sign-out this page doesn't see leaves behind.
   */
  const openReplica = async (createDb: CreateAccountDb, account: AccountHandle) => {
    opening.add(account.id);
    try {
      // Without clearOnSignOut nothing is recorded, but the store is held
      // all the same: a wipe from a tab that has clearOnSignOut must wait.
      const release = replicas
        ? await replicas.hold({
            account: account.id,
            kind: rememberBackendUser(account) ? "backend" : "device",
            identity: account.identity,
          })
        : await holdReplicaStore(registry, account.id, () => deleteStore(account.id));
      let client: JazzClient;
      try {
        client = await openLocalFirst(createDb, account);
      } catch (error) {
        await release();
        // Every tab with the store open holds it, also one of an earlier version.
        waitForTabsToo(error, () => replicaStoreInUse(registry, account.id));
        throw error;
      }
      const shutdown = client.shutdown.bind(client);
      client.shutdown = async (options) => {
        try {
          await shutdown(options);
        } finally {
          await release();
        }
      };
      return client;
    } finally {
      opening.delete(account.id);
    }
  };
  /**
   * Open `account`'s local-first client where the session can't run thin: a
   * tab of another deployment that holds the store gets a few seconds to
   * close before the start fails and says so.
   */
  const openReplicaPatiently = (createDb: CreateAccountDb, account: AccountHandle) => {
    const deadline = Date.now() + HELD_BY_ANOTHER_WORKER_PATIENCE_MS;
    return startOnceReleased(
      () => openReplica(createDb, account),
      () => Date.now() >= deadline,
    );
  };
  /**
   * How this page signs a local-first account out under `clearOnSignOut`:
   * upload what the store holds (every tab's writes, and earlier visits') as
   * far as the server accepts it, count the rest, close this tab's client (letting go of its hold), then
   * wipe as the last tab out. While another tab holds the store it doesn't:
   * that tab decides. Resolves whether the store is gone.
   */
  const wipeSignedOut = async (client: JazzClient, account: AccountHandle) => {
    // Loaded first: a chunk that won't load fails the sign-out while the
    // client still works, rather than after it closed.
    await loadLocalFirst!();
    const pendingUploads = await client.db.uploadStoredWrites(5_000);
    try {
      await client.shutdown();
    } catch (error) {
      // A store that never opened is wiped all the same: the user left.
      if (pendingUploads !== undefined) throw error;
      console.error("Jazz signed out, but closing the signed-out client failed.", error);
    }
    return (await replicas!.signedOut(account.id, pendingUploads ?? "unknown")) !== "held";
  };
  let session: BrowserJazzSession | undefined;

  const openLocalFirst = (createDb: CreateAccountDb, account: AccountHandle) =>
    createRegisteredJazzClient("web", { ...clientConfig, account }, createDb);

  if (deviceOnly) {
    const missing = deviceAccountStoreMissing(accounts, "serverUrl: null (a device-only client)");
    if (missing) throw missing;
    const { createClient } = await loadLocalFirst!();
    session = await createJazzSessionOwner({
      accounts,
      initial: "local-first",
      clearOnSignOut: wipesOnSignOut,
      wipeSignedOut: replicas ? wipeSignedOut : undefined,
      openClient: (account) =>
        keepsDataOnDevice
          ? openReplicaPatiently(createClient, account)
          : openLocalFirst(createClient, account),
      // No backend says who is signed in: there is nothing to ask again.
      decorate: () => ({ reauthenticate: async () => {} }),
    });
    if (replicas) watchReplicas(session, replicas);
    return session;
  }

  const upgrade = async (loader: LocalFirstLoader) => {
    let upgraded: AccountHandle | undefined;
    await replaceJazzSessionClient<JazzClient>(
      session!,
      async (current, account) => {
        let next: JazzClient;
        try {
          const { createClient } = await loader();
          next = await openReplica(createClient, account);
        } catch (error) {
          // The session stays on this thin client: say why on its snapshot
          // (`localFirstUnavailable`), not only in the console.
          if (session?.getSnapshot().client === current) {
            markLocalFirstUnavailable(current, describeLocalFirstFailure(error));
            notifyJazzSessionClientChanged(session);
          }
          throw error;
        }
        try {
          await prefetchThinQueries(current.db, next.db);
          await handOffThinWrites(current.db, next.db);
        } catch (error) {
          await next.shutdown().catch(() => {});
          throw error;
        }
        upgraded = account;
        return next;
      },
      (current, next) => {
        clearLocalFirstUnavailable(current);
        upgradesInPlace.get(current)!(next);
      },
    );
    // Only once the session took the new client: a superseded upgrade
    // (a logout or account switch meanwhile) is not remembered.
    if (upgraded) upgrades.remember(upgraded);
  };

  const openThin = async (account: AccountHandle) => {
    const thin = await createRegisteredJazzClient(
      "web-thin",
      { ...clientConfig, account },
      createThinDb,
    );
    let pending: Promise<void> | undefined;
    // With the app's loader, an operation on an encrypted column waits for
    // the upgrade, and starts it if it hasn't started.
    setLocalFirstUpgrader(
      thin.db,
      (loader) => {
        // Already handed over: a late call (a refusal's deferred start, or a
        // wait that began before the hand-over) has nothing left to upgrade.
        if (!isThinDb(thin.db)) return Promise.resolve();
        pending ??= upgrade(loader).finally(() => {
          pending = undefined;
        });
        return pending;
      },
      loadLocalFirst,
    );
    return upgradableClient(thin);
  };

  const openThinBecause = async (account: AccountHandle, error: unknown, generic: string) => {
    const info = describeLocalFirstFailure(error);
    console.warn(localFirstUnavailableWarning(info, generic, "starting thin"), error);
    const client = await openThin(account);
    markLocalFirstUnavailable(client, info);
    return client;
  };

  const openClient = async (account: AccountHandle) => {
    if (loadLocalFirst && (localFirst === "now" || upgrades.has(account))) {
      let module: LocalFirstModule;
      try {
        module = await loadLocalFirst();
      } catch (error) {
        // Asked for local-first now: running thin would quietly break what
        // the app needs it for (offline, db.transaction).
        if (localFirst === "now") throw error;
        // A chunk that no longer loads (renamed by a deploy, or the network)
        // costs the app its offline start, not the session: it runs thin,
        // and the background upgrade tries the loader again.
        return openThinBecause(
          account,
          error,
          "Jazz could not load the local-first client; starting thin.",
        );
      }
      if (localFirst === "now") return openReplicaPatiently(module.createClient, account);
      try {
        return await openReplica(module.createClient, account);
      } catch (error) {
        if (!heldByAnotherWorker(error)) throw error;
        // Nobody knows when that tab closes: the server has the data too, and
        // the background upgrade moves to the store once it is free.
        return openThinBecause(
          account,
          error,
          "A tab of another deployment holds Jazz's local store; starting thin until it lets go.",
        );
      }
    }
    return openThin(account);
  };

  session = await createJazzSessionOwner({
    accounts,
    initial: coreInitial(initial),
    clearOnSignOut: wipesOnSignOut,
    ...(replicas
      ? {
          wipeSignedOut,
          // A thin tab holds no store: any hold is another tab's.
          storeHeldElsewhere: (account: AccountHandle) => replicas.heldByATab(account.id),
        }
      : {}),
    openClient,
    decorate: followUser({
      registry,
      // Checks and the sync connection's renewals may both refresh the
      // app's session: one lock for both, so its cookie rotates once.
      events: browserBackendWatchEvents(
        `jazz-account:${registry}`,
        sessionRefreshLockName(registry),
      ),
      linkGuest: linkDeviceAccountOnSignUp,
      forgotten: (account) => accountForgotten(accounts, account.id),
      watchAccounts: (changed) => watchStoredSelection(accounts, changed),
      // Ask "who is signed in" the way sign-in asks: through the app's own
      // `fetch` when it gives one, and with its bearer when it has no cookies.
      ...(bearer
        ? { fetch: bearerFetch(bearer, config.fetch) }
        : config.fetch
          ? { fetch: config.fetch }
          : {}),
      onSignedOut,
    }),
  });
  if (loadLocalFirst) upgradeInBackground(session, loadLocalFirst);
  if (replicas) watchReplicas(session, replicas);
  await firstBackendAnswer(session);
  return session;
}

/**
 * Run `replicas.reconcile()` (wipe what signed-out users left on this
 * device) once the session has followed the backend's first answer, and
 * again whenever something may have changed: the session settles after a
 * transition, another tab changes the ledger, or the page becomes visible.
 * Nothing polls.
 */
function watchReplicas(session: BrowserJazzSession, replicas: ReplicaLifecycle) {
  let started = false;
  let lastStatus: string | undefined;
  const reconcile = () => {
    if (!started || session.getSnapshot().status === "closed") return;
    void replicas.reconcile();
  };
  const onStorage = (event: StorageEvent) => {
    if (
      event.key === null ||
      event.key.startsWith(replicas.ledger.prefix) ||
      event.key === replicas.ledger.legacyKey
    )
      reconcile();
  };
  const onVisibility = () => {
    if (globalThis.document?.visibilityState === "visible") reconcile();
  };
  globalThis.addEventListener?.("storage", onStorage);
  globalThis.document?.addEventListener?.("visibilitychange", onVisibility);
  const unsubscribe = session.subscribe(() => {
    const { status } = session.getSnapshot();
    if (status === "closed") {
      unsubscribe();
      globalThis.removeEventListener?.("storage", onStorage);
      globalThis.document?.removeEventListener?.("visibilitychange", onVisibility);
      return;
    }
    const settled = status === "ready" || status === "signed-out";
    if (settled && status !== lastStatus) reconcile();
    lastStatus = status;
  });
  void backendAnswered(session)
    .then(() => settledSession(session))
    .then(() => {
      started = true;
      lastStatus = session.getSnapshot().status;
      reconcile();
    });
}

/** How long a start that needs the store waits for a tab of another deployment before it fails. */
const HELD_BY_ANOTHER_WORKER_PATIENCE_MS = 5_000;

/** Resolves once `session` is ready or signed out. */
function settledSession(session: BrowserJazzSession): Promise<void> {
  return new Promise((resolve) => {
    const check = () => {
      const { status } = session.getSnapshot();
      if (status !== "ready" && status !== "signed-out" && status !== "closed") return false;
      stop?.();
      resolve();
      return true;
    };
    let stop: (() => void) | undefined;
    if (!check()) stop = session.subscribe(() => void check());
  });
}

const upgradesInPlace = new WeakMap<JazzClient, (next: JazzClient) => void>();

/**
 * The session's client while it is thin, and after it upgrades: the upgrade
 * moves its work to the local-first client in place, so its `db`, its query
 * cache and the app's component state all carry on. The thin `Db` becomes a
 * handle on the local-first one (see `Db.adoptSuccessor`), and its own
 * runtime stops once its writes are uploaded.
 */
function upgradableClient(thin: JazzClient): JazzClient {
  let inner = thin;
  const client: JazzClient = attachSubscriptionStore(
    {
      db: thin.db,
      get session() {
        return inner.session;
      },
      async shutdown(options?: ShutdownOptions) {
        if (inner === thin) return thin.shutdown(options);
        // Both runtimes stop the same way: with `waitForSync`, after their
        // writes upload; without, straight away (a close, or a sign-out
        // that wipes this device).
        await Promise.all([inner.shutdown(options), thin.db.stopOwnRuntime(options)]);
        // Its query cache served the app until now.
        await thin.shutdown();
      },
    },
    getSubscriptionStore(thin),
  );
  upgradesInPlace.set(client, (next) => {
    // The thin Db starts uploading what it still holds and stops once done.
    thin.db.adoptSuccessor(next.db);
    inner = next;
  });
  return client;
}

/**
 * Upgrade each thin client the session opens, once the page has loaded and
 * the browser is idle. A failed upgrade leaves the app on the thin client.
 */
function upgradeInBackground(session: BrowserJazzSession, loader: LocalFirstLoader) {
  const attempted = new WeakSet<object>();
  const check = () => {
    const { status, client } = session.getSnapshot();
    if (status !== "ready" || !client || attempted.has(client)) return;
    attempted.add(client);
    const superseded = () => {
      const now = session.getSnapshot();
      return (
        now.status === "closed" ||
        now.status === "signed-out" ||
        (!!now.client && now.client !== client)
      );
    };
    const upgrade = async () => {
      let refusals = 0;
      let held: unknown = localFirstUnavailableOf(client)?.error;
      while (!superseded()) {
        // A tab of another deployment holds the store: try once it lets go.
        if (heldByAnotherWorker(held)) {
          if (!(await otherWorkerReleased(held, superseded, refusals))) return;
          // An operation of the session is under way: it may keep this client.
          if (session.getSnapshot().client !== client) continue;
        }
        if (session.getSnapshot().client !== client) return;
        try {
          return await client.db.upgradeToLocalFirst(loader);
        } catch (error) {
          if (heldByAnotherWorker(error)) {
            if (refusals === 0 && !heldByAnotherWorker(held))
              console.warn(
                "A tab of another deployment holds Jazz's local store; staying thin until it lets go.",
                error,
              );
            refusals += 1;
            held = error;
            continue;
          }
          if (session.getSnapshot().client !== client) return;
          console.warn(
            localFirstUnavailableWarning(
              describeLocalFirstFailure(error),
              "Jazz could not upgrade to the local-first client; staying thin.",
              "staying thin",
            ),
            error,
          );
          return;
        }
      }
    };
    void afterPageLoad().then(upgrade);
  };
  const stop = session.subscribe(() => {
    if (session.getSnapshot().status === "closed") {
      stop();
      return;
    }
    check();
  });
  check();
}

function afterPageLoad(): Promise<void> {
  if (typeof window === "undefined" || typeof document === "undefined") return Promise.resolve();
  const loaded =
    document.readyState === "complete"
      ? Promise.resolve()
      : new Promise<void>((resolve) =>
          window.addEventListener("load", () => resolve(), { once: true }),
        );
  return loaded.then(
    () =>
      new Promise<void>((resolve) => {
        if (typeof window.requestIdleCallback === "function")
          window.requestIdleCallback(() => resolve(), { timeout: 2_000 });
        else setTimeout(resolve, 0);
      }),
  );
}

/**
 * Which accounts this browser has upgraded to local-first, so their next
 * visit opens local-first straight away (and works offline).
 */
function localFirstMemory(registry: string) {
  const key = `jazz-local-first-v1:${encodeURIComponent(registry)}`;
  const read = (): string[] => {
    try {
      const value = JSON.parse(globalThis.localStorage?.getItem(key) ?? "[]");
      return Array.isArray(value) ? value.filter((id) => typeof id === "string") : [];
    } catch {
      return [];
    }
  };
  return {
    has: (account: AccountHandle) => read().includes(account.id),
    remember(account: AccountHandle) {
      const ids = read();
      if (ids.includes(account.id)) return;
      try {
        globalThis.localStorage?.setItem(key, JSON.stringify([...ids, account.id]));
      } catch {
        // Without storage the next visit starts thin again and upgrades.
      }
    },
  };
}

/** `localFirst`, checked: a timing the session can't honour fails by name. */
function refuseLocalFirstTiming(localFirst: unknown, loader: LocalFirstLoader | undefined): void {
  if (localFirst === undefined || localFirst === "background") return;
  if (localFirst !== "now")
    throw new Error(
      `Unknown localFirst ${JSON.stringify(localFirst)}; expected "now" or "background"`,
    );
  if (!loader)
    throw new Error(
      'localFirst: "now" opens the local-first client, which needs the `client` loader: pass client: () => import("jazz-tools/local-first")',
    );
}
