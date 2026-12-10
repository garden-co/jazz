import { accountRegistryUrl } from "./context.js";
import { publishBeforeSignIn } from "../runtime/local-first-sign-in.js";
import { accountAppId } from "./local-first.js";
import { clientScope, DEFAULT_SERVER_URL } from "../runtime/client-scope.js";
import {
  foundingKey,
  prepareAccountManager,
  readableSelection,
  type AccountStore,
  type FoundingAnswer,
} from "./persistence.js";
import { markProcessOnly, processAccountStore } from "./process-store.js";
import type { RuntimeSourcesConfig } from "../runtime/context.js";
import type { AppBearer } from "./enrollment.js";

export interface AccountManagerConfig {
  /**
   * Backend and test code only; a browser client leaves it out and is scoped
   * by `serverUrl` (see `clientScope`).
   */
  appId?: string;
  /** The app id an existing local-first app's users were created under. */
  scope?: string;
  /**
   * The app's Jazz endpoint (default `"/jazz"`, its own backend), or `null`
   * to keep Jazz on this device only, with no server and no sign-in.
   */
  serverUrl?: string | null;
  env?: string;
  runtimeSources?: RuntimeSourcesConfig;
  /**
   * Where this device keeps its accounts' selection and device account keys.
   * A browser page or worker defaults to localStorage; only that default
   * reopens the last external account before its provider confirms it.
   * Elsewhere (Node, Deno, Bun, a CLI) the default keeps the selection in
   * memory for this process, which is enough for a user your backend names
   * (`bearer`); a device account there needs a durable store (a file, the OS
   * keychain) and is refused without one (`DeviceAccountNeedsStoreError`).
   * React Native requires one; `jazz-tools/expo` supplies it.
   */
  store?: AccountStore;
  /**
   * The `fetch` sign-in requests to the app's backend go through (default:
   * the global one), as for a test or a proxy. The backend
   * names the user by the cookie a browser sends on the sync connection too,
   * so a bearer this adds would sign in but never sync: pass `bearer`
   * instead. Outside a browser page or worker (Node, Deno, a CLI) without
   * `bearer`, the session's `refresh()` and `linkDeviceAccount()` refuse
   * without calling it.
   */
  fetch?: typeof fetch;
  /**
   * Hosts without cookies only (Node, Deno, Bun, a CLI): the app's own token
   * for its backend, read whenever it is needed. It is sent as
   * `Authorization: Bearer` when signing in through the backend
   * (`refresh()`, `linkDeviceAccount()`) and on every sync connection,
   * thin and local-first, where the backend's `authenticate` reads who the
   * user is. Return null while no one is signed in.
   *
   * Not supported yet in a browser page or worker, whose sync connection
   * can't carry a header: there the backend's cookie names the user. On
   * React Native it is refused here: pass `bearer` to `createJazzClient`
   * from `jazz-tools/react-native` or `jazz-tools/expo` instead.
   */
  bearer?: AppBearer;
}

/** Signs a local-first account's token for `audience` (see `prepareAccountManager`). */
export type LocalFirstTokenMinter = (secret: string, audience: string) => string;

/**
 * @internal The browser account manager, with token signing supplied by the
 * caller: the WASM runtime for `jazz-tools`, plain JS for the thin client.
 */
export async function createAccountManagerWithMinter(
  config: AccountManagerConfig,
  mintToken: LocalFirstTokenMinter,
  options: {
    rememberBackendUser?: boolean;
    /**
     * The app encrypts end to end: on a device with no device account yet,
     * wait until the backend names the app id to found one under (its
     * encryption domain), rather than found it under the endpoint offline.
     */
    encrypts?: boolean;
    /** This host's tokens can be the composite kind: publish its key before it signs in. */
    publishesKeys?: boolean;
  } = {},
) {
  if (config.bearer !== undefined) {
    if (typeof config.bearer !== "function")
      throw new Error("bearer must be a function that returns the app's token (or null)");
    if (sendsCookies())
      throw new Error(
        "bearer is not supported yet in a browser page or worker: its sync connection can't carry the token. There the app's backend names the user by its cookie; leave bearer out.",
      );
    // React Native's WebSocket takes headers in another argument: its own
    // entry sends the bearer on the native sync connection.
    if ((globalThis as { navigator?: { product?: string } }).navigator?.product === "ReactNative")
      throw new Error(
        "bearer from jazz-tools/client is not supported on React Native: use createJazzClient from jazz-tools/react-native or jazz-tools/expo, whose bearer the native sync connection sends.",
      );
    if (config.serverUrl === null)
      throw new Error("bearer signs in through the app's backend: a device-only client has none");
  }
  const registry = clientRegistryUrl(config);
  const scope = clientScope({
    ...config,
    serverUrl: resolvedServerUrl(config),
  });
  // A browser page or worker keeps the selection in localStorage. Any other
  // host (Node, Deno, Bun, a CLI) without a store of its own keeps it for
  // this process only: enough for a user the backend names (by bearer), not
  // for a device account, whose key would be lost on exit.
  const browserStorage = keepsBrowserStorage();
  const store =
    config.store ??
    (browserStorage
      ? browserAccountStore(
          registry,
          config.env ?? "dev",
          config.scope?.trim() ? accountAppId(config.scope.trim()) : undefined,
        )
      : processAccountStore());
  const manager = await prepareAccountManager({
    appId: scope,
    registry,
    store,
    mintToken,
    ...(options.publishesKeys ? publishOption(config, registry, scope) : {}),
    fetch:
      config.serverUrl === null
        ? deviceOnlyFetch
        : sendsCookies() || config.bearer
          ? config.fetch
          : cookielessFetch,
    bearer: config.bearer,
    rememberBackendUser: options.rememberBackendUser,
    ...foundingOption(config, registry, {
      encrypts: options.encrypts,
      fetch: config.fetch,
      // A sign-in only this host can't make (no cookies, no bearer) is
      // refused before any request: it asks nothing first.
      beforeSignIn: sendsCookies() || !!config.bearer,
    }),
  });
  if (!config.store) {
    if (browserStorage)
      browserSelectionKeys.set(manager, selectionKey(registry, config.env ?? "dev"));
    else markProcessOnly(manager);
  }
  return manager;
}

// The localStorage key each browser account manager keeps its selection under.
const browserSelectionKeys = new WeakMap<object, string>();

/**
 * @internal Call `onChange` whenever another tab writes the selection the
 * browser account manager `accounts` keeps (a `storage` event). A manager
 * with a store of its own, or outside a browser page, never calls it.
 */
export function watchStoredSelection(accounts: object, onChange: () => void): () => void {
  const key = browserSelectionKeys.get(accounts);
  if (key === undefined || typeof window === "undefined") return () => {};
  const listener = (event: StorageEvent) => {
    if (event.key === key || event.key === null) onChange();
  };
  window.addEventListener("storage", listener);
  return () => window.removeEventListener("storage", listener);
}

/**
 * @internal `prepareAccountManager`'s `publish` option: an updated client of
 * the backend at `registry` publishes a device account's composite key before
 * it signs in (see `publishBeforeSignIn`); a device-only client has no
 * backend to publish to.
 */
export function publishOption(
  config: { appId?: string; serverUrl?: string | null; fetch?: typeof fetch },
  registry: string,
  scope: string,
): { publish?: (secret: string) => Promise<void> } {
  if (config.serverUrl === null) return {};
  return {
    publish: (secret: string) =>
      publishBeforeSignIn({
        secret,
        audience: scope,
        registry,
        appId: config.appId?.trim()
          ? accountAppId(config.appId.trim())
          : () =>
              learnFounding(registry, config.fetch).then((answer) =>
                answer.answered ? answer.appId : undefined,
              ),
        fetch: config.fetch,
      }),
  };
}

/**
 * @internal `prepareAccountManager`'s `founding` option for a client of the
 * backend at `registry`: a client scoped by its endpoint (a browser, a
 * React Native or Expo app) learns its app's id from its backend and founds
 * new device accounts under it; one that names its scope (an app id its
 * users' accounts were founded under) or its app id keeps that, and a
 * device-only client has no backend to ask.
 */
export function foundingOption(
  config: { appId?: string; scope?: string; serverUrl?: string | null },
  registry: string,
  options: {
    encrypts?: boolean;
    fetch?: typeof fetch;
    /** This host can sign in through the backend: learn the app id before it does. */
    beforeSignIn?: boolean;
  } = {},
): {
  founding?: {
    learn(): Promise<FoundingAnswer>;
    locate(proof: string): ReturnType<typeof locateFounding>;
    required?: boolean;
    beforeSignIn?: boolean;
  };
} {
  if (config.serverUrl === null || config.appId?.trim() || config.scope?.trim()) return {};
  return {
    founding: {
      learn: () => learnFounding(registry, options.fetch),
      // A restored key opens the account it was founded as: the backend
      // says where (see `locateFounding`).
      locate: (proof: string) => locateFounding(registry, proof, options.fetch),
      required: options.encrypts,
      beforeSignIn: options.beforeSignIn,
    },
  };
}

/** How long a client waits for its backend to name the app id to found device accounts under. */
const FOUNDING_TIMEOUT_MS = 5_000;

/**
 * @internal Ask the app's backend which app id to found device accounts under
 * (`createJazz` answers `<registry>/founding`). The route takes no
 * credential (the app id names the app, it isn't secret), so it answers a
 * client in any mode: cookie, bearer or a device account. A backend that names none, or
 * predates the route (404), answers too: its device accounts found under the
 * endpoint. Anything else (no response, any other status) is unanswered.
 */
export async function learnFounding(
  registry: string,
  fetcher: typeof fetch = globalThis.fetch,
): Promise<FoundingAnswer> {
  const controller = typeof AbortController === "undefined" ? undefined : new AbortController();
  const timer = setTimeout(() => controller?.abort(), FOUNDING_TIMEOUT_MS);
  try {
    const response = await withinFoundingTimeout(
      fetcher(`${registry.replace(/\/$/, "")}/founding`, {
        method: "GET",
        credentials: "omit",
        cache: "no-store",
        ...(controller ? { signal: controller.signal } : {}),
      }),
    );
    // A backend without the route names none; any other refusal (a 5xx, a
    // proxy's 401, 408 or 429) is no answer: a root's namespace is for good.
    if (response.status === 404) return { answered: true };
    if (!response.ok) return { answered: false };
    const body = (await response.json().catch(() => null)) as { appId?: unknown } | null;
    if (!body || typeof body !== "object") return { answered: false };
    const appId = body.appId;
    return typeof appId === "string" && UUID.test(appId)
      ? { answered: true, appId: appId.toLowerCase() }
      : { answered: true };
  } catch {
    return { answered: false };
  } finally {
    clearTimeout(timer);
  }
}
/**
 * @internal Where the account of the key `proof` is signed by was founded,
 * per `createJazz`'s founding route.
 */
export async function locateFounding(
  registry: string,
  proof: string,
  fetcher: typeof fetch = globalThis.fetch,
): Promise<{ appId?: string; founded: "app" | "endpoint" | null; inferred?: true } | undefined> {
  const controller = typeof AbortController === "undefined" ? undefined : new AbortController();
  const timer = setTimeout(() => controller?.abort(), FOUNDING_TIMEOUT_MS);
  try {
    const response = await withinFoundingTimeout(
      fetcher(`${registry.replace(/\/$/, "")}/founding`, {
        // A plain-text POST: a page on another origin sends it with no preflight.
        method: "POST",
        credentials: "omit",
        cache: "no-store",
        headers: { "content-type": "text/plain" },
        body: proof,
        ...(controller ? { signal: controller.signal } : {}),
      }),
    );
    // A backend from before the route founds every device account under
    // its endpoint.
    if (response.status === 404) return { founded: "endpoint", inferred: true };
    if (!response.ok) return undefined;
    const body = (await response.json().catch(() => null)) as {
      appId?: unknown;
      founded?: unknown;
    } | null;
    if (!body || typeof body !== "object") return undefined;
    // One that names no app id founds them all under the endpoint.
    if (body.appId === undefined) return { founded: "endpoint", inferred: true };
    if (typeof body.appId !== "string" || !UUID.test(body.appId)) return undefined;
    const founded = body.founded;
    if (founded !== "app" && founded !== "endpoint" && founded !== null) return undefined;
    return { appId: body.appId.toLowerCase(), founded };
  } catch {
    return undefined;
  } finally {
    clearTimeout(timer);
  }
}
/**
 * `request`, or a rejection once the founding timeout passes: an app's own
 * `fetch` may not honour the abort signal, and nothing may wait on it for
 * longer than that.
 */
function withinFoundingTimeout(request: Promise<Response>): Promise<Response> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(
      () => reject(new Error("the founding lookup timed out")),
      FOUNDING_TIMEOUT_MS,
    );
  });
  return Promise.race([request, timeout]).finally(() => clearTimeout(timer));
}
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/**
 * Where a device-only client (`serverUrl: null`) says its accounts are
 * registered. Nothing is ever sent there: such a client only creates and
 * opens local-first accounts, which need no registry request.
 */
const DEVICE_ONLY_ENDPOINT = "https://device-only.invalid/jazz";

/** `serverUrl` as a browser client resolves it: `"/jazz"` when left out, `null` for device-only. */
export function resolvedServerUrl(config: { serverUrl?: string | null }): string | null {
  return config.serverUrl === null ? null : (config.serverUrl ?? DEFAULT_SERVER_URL);
}

/** @internal The account registry a browser client's accounts belong to. */
export function clientRegistryUrl(config: {
  appId?: string;
  scope?: string;
  serverUrl?: string | null;
}): string {
  const serverUrl = resolvedServerUrl(config);
  return accountRegistryUrl(
    serverUrl ?? DEVICE_ONLY_ENDPOINT,
    clientScope({ ...config, serverUrl }),
  );
}

/** @internal What sign-in requests of a device-only client get: a clear refusal. */
export const deviceOnlyFetch: typeof fetch = () =>
  Promise.reject(
    new Error(
      "Jazz runs on this device only (serverUrl: null), so it can't sign in through a backend. Set serverUrl to use refresh() or linkDeviceAccount().",
    ),
  );

/**
 * Whether this is a browser page or worker, the hosts that send the app's
 * cookies on Jazz's sync connection. A user the backend signs in holds no
 * Jazz credential of their own: the backend's cookie is what names them on
 * every connection, so on a host without one the session would report
 * signed in and never sync. It checks for the host, not for the cookie: a
 * DOM emulation (jsdom, happy-dom) passes, and a Node process that adds a
 * session to its own fetch and WebSocket does not.
 */
function sendsCookies(): boolean {
  return (
    typeof document !== "undefined" ||
    typeof (globalThis as { WorkerGlobalScope?: unknown }).WorkerGlobalScope !== "undefined"
  );
}

/**
 * Whether the default account store is the browser's (localStorage, with Web
 * Locks for atomic updates): on a browser page or worker, which refuses
 * precisely when either is missing, and on any host that has both. Elsewhere
 * (Node, Bun, Deno without Web Locks) the default keeps the selection in
 * memory (`processAccountStore`).
 */
function keepsBrowserStorage(): boolean {
  if (sendsCookies()) return true;
  try {
    return (
      typeof localStorage !== "undefined" &&
      localStorage !== null &&
      typeof navigator !== "undefined" &&
      !!(navigator as { locks?: unknown }).locks
    );
  } catch {
    // A host whose localStorage getter throws.
    return false;
  }
}

/**
 * @internal What sign-in requests of a host without cookies get (Node, Deno,
 * Bun, a CLI) without a bearer: a clear refusal, naming `bearer`.
 */
export const cookielessFetch: typeof fetch = () =>
  Promise.reject(
    new Error(
      "refresh() and linkDeviceAccount() need a browser: the app's backend names the signed-in user by the cookie a browser sends on Jazz's sync connection, and this host sends none. Pass the app's token as bearer instead (on createJazzClient, from jazz-tools/react-native or jazz-tools/expo on React Native). A server acts for its users through jazz-tools/backend (jazz.sessionFor and client.forUser).",
    ),
  );

const SELECTION_PREFIX = "jazz-account-selection-v1:";

/**
 * The copy of a selection's founding record (`foundingApp`, `foundings`, see
 * `persistence.ts`) kept beside it. An older client in another tab (a page
 * loaded before a deploy, a rollback) rewrites the selection without those
 * fields, which would make a root founded under the app's id look founded
 * under the endpoint: another account. The copy restores them. It names no
 * key (entries are keyed by a digest of the root) and follows the record:
 * an entry for a root the record no longer keeps is dropped with it.
 */
const FOUNDING_PREFIX = "jazz-account-founding-v1:";

/** `value` with the founding record the copy keeps for its roots, where it lost them. */
function withKeptFoundings(value: string | null, copyKey: string): string | null {
  if (value === null) return value;
  let copy: { foundingApp?: unknown; foundings?: Record<string, unknown> } | null;
  try {
    copy = JSON.parse(localStorage.getItem(copyKey) ?? "null");
  } catch {
    return value;
  }
  if (!copy || typeof copy !== "object") return value;
  let parsed: { roots?: unknown; foundingApp?: unknown; foundings?: Record<string, unknown> };
  try {
    parsed = JSON.parse(value);
  } catch {
    return value;
  }
  if (!parsed || !Array.isArray(parsed.roots)) return value;
  let changed = false;
  if (parsed.foundingApp === undefined && typeof copy.foundingApp === "string") {
    parsed.foundingApp = copy.foundingApp;
    changed = true;
  }
  const kept = copy.foundings && typeof copy.foundings === "object" ? copy.foundings : {};
  for (const root of parsed.roots) {
    if (typeof root !== "string") continue;
    const entry = foundingKey(root);
    const founding = kept[entry];
    if (typeof founding !== "string" || parsed.foundings?.[entry] !== undefined) continue;
    (parsed.foundings ??= {})[entry] = founding;
    changed = true;
  }
  return changed ? JSON.stringify(parsed) : value;
}

/** Keep the copy of `value`'s founding record (see `FOUNDING_PREFIX`). */
function keepFoundings(value: string, copyKey: string): void {
  try {
    const parsed = JSON.parse(value) as { foundingApp?: unknown; foundings?: unknown };
    if (parsed.foundingApp === undefined && parsed.foundings === undefined) {
      localStorage.removeItem(copyKey);
      return;
    }
    localStorage.setItem(
      copyKey,
      JSON.stringify({ foundingApp: parsed.foundingApp, foundings: parsed.foundings }),
    );
  } catch {
    // The record itself landed; the copy catches up on the next write.
  }
}

/**
 * The key of the selection an earlier client of the app `scope` names kept on
 * this origin: alpha.59's, whose browsers reached the Jazz server directly,
 * so its registry is `<server>/apps/<scope>/accounts` with nothing before
 * `/apps`. With no such key, or several (one app reached through more than
 * one Jazz server on this origin), there is nothing to take over: this client
 * starts afresh rather than guess which of them its guest was.
 */
function earlierSelectionKey(scope: string, env: string): string | null {
  const suffix = `:${encodeURIComponent(env)}`;
  const found: string[] = [];
  for (let index = 0; index < localStorage.length; index++) {
    const key = localStorage.key(index);
    if (!key?.startsWith(SELECTION_PREFIX) || !key.endsWith(suffix)) continue;
    try {
      const registry = decodeURIComponent(key.slice(SELECTION_PREFIX.length, -suffix.length));
      if (new URL(registry).pathname === `/apps/${scope}/accounts`) found.push(key);
    } catch {
      // Not a registry URL.
    }
  }
  return found.length === 1 ? found[0]! : null;
}

/**
 * The earlier selection's value, when this client can read it. One it can't
 * is left alone: it would refuse every start of this client, where without
 * it the client starts afresh.
 */
function earlierSelection(key: string | null): string | null {
  const value = key === null ? null : localStorage.getItem(key);
  return value !== null && readableSelection(value) ? value : null;
}

/**
 * Take the roots this write let go of (a guest forgotten once linked, so the
 * device can't reopen it) out of the earlier selection too, so neither a
 * restore from it nor a rollback brings the guest back. Only those: the
 * earlier selection may hold roots this client never had, such as a guest
 * created there during a rollback.
 */
function scrubEarlierSelection(key: string, previous: string | null, next: string): void {
  if (previous === null) return;
  const kept = (JSON.parse(next) as { roots: string[] }).roots;
  const dropped = (JSON.parse(previous) as { roots: string[] }).roots.filter(
    (root) => !kept.includes(root),
  );
  if (dropped.length === 0) return;
  const earlier = earlierSelection(key);
  if (earlier === null) return;
  const value = JSON.parse(earlier) as { roots: string[]; selected: number | null };
  const selected = value.selected === null ? undefined : value.roots[value.selected];
  const remaining = value.roots.filter((root) => !dropped.includes(root));
  if (remaining.length === value.roots.length) return;
  value.roots = remaining;
  value.selected =
    selected === undefined || !remaining.includes(selected) ? null : remaining.indexOf(selected);
  try {
    localStorage.setItem(key, JSON.stringify(value));
  } catch {
    // This client's own write already landed; the earlier entry keeps the
    // root until a later write that drops it again.
  }
}

/**
 * `scope`: the app id a client keeping earlier local-first users names. When
 * this registry holds no selection yet, it starts from the one those users'
 * earlier client kept, copied: the earlier key stays as it was, so that
 * client still finds it after a rollback.
 */
function selectionKey(registry: string, env: string): string {
  return `${SELECTION_PREFIX}${encodeURIComponent(registry)}:${encodeURIComponent(env)}`;
}

function browserAccountStore(registry: string, env: string, scope?: string): AccountStore {
  if (typeof localStorage === "undefined") {
    throw new Error(
      "This browser has no localStorage to keep Jazz's account selection in: pass createJazzClient a `store` (an AccountStore: { read, update })",
    );
  }
  if (typeof navigator === "undefined" || !navigator.locks) {
    throw new Error(
      "This browser has no Web Locks, which Jazz's default account store needs: pass createJazzClient a `store` (an atomic AccountStore: { read, update })",
    );
  }
  const key = selectionKey(registry, env);
  const earlierKey = () => (scope === undefined ? null : earlierSelectionKey(scope, env));
  const foundings = `${FOUNDING_PREFIX}${encodeURIComponent(registry)}:${encodeURIComponent(env)}`;
  const current = () =>
    withKeptFoundings(localStorage.getItem(key) ?? earlierSelection(earlierKey()), foundings);
  return {
    async read() {
      return current();
    },
    async update(transform) {
      await navigator.locks.request(key, () => {
        const previous = current();
        const next = transform(previous);
        localStorage.setItem(key, next);
        keepFoundings(next, foundings);
        const earlier = earlierKey();
        if (earlier !== null && earlier !== key) scrubEarlierSelection(earlier, previous, next);
      });
    },
  };
}
