import {
  createAccountManagerWithRuntime,
  rememberBackendUser,
  type AppBearer,
  type BackendAccountHost,
  type JWTAuth,
  type RememberedBackendUser,
} from "./enrollment.js";
import {
  hasAuthorToken,
  isMarkedPublished,
  renewsAfterRefusal,
} from "../runtime/local-first-sign-in.js";
import { tokenMechanism } from "../local-first-auth/composite.js";
import type { AccountHandle, AccountManager } from "./state.js";
import { accountAppId, localFirstAccountId, localFirstFactory } from "./local-first.js";
import { parseJwtPayload } from "../runtime/client-session.js";
import { generateAuthSecret } from "../runtime/auth-secret-store.js";
import { parseAuthSecret } from "../runtime/auth-secret-codec.js";
import { AccountAuthError } from "./registry-client.js";
import { sha256 } from "@noble/hashes/sha2.js";
import { bytesToHex } from "@noble/hashes/utils.js";

/** Platform storage: use browser storage or an OS-protected store on native hosts. */
export interface AccountStore {
  read(): Promise<string | null>;
  /** Atomically read/transform/write across every manager sharing this store.
   * The callback is synchronous and may be retried by a transactional host.
   * Resolve only after the replacement is durable; leave the old value on failure.
   */
  update(transform: (current: string | null) => string): Promise<void>;
}

// Local helper preferences, not a database/wire codec. Keep every local root:
// logout clears selection but must never destroy the only key to offline data.
// The one exception is a manager with `rememberBackendUser: false` (as
// `clearOnSignOut` sets): a guest root linked to a backend user is no one's
// only key (the backend signs them in), and leaving it would let the next
// person on the device reopen that user.
//
// `forgottenAccounts` (optional) is the tombstone for those roots: the
// accounts they founded, never the roots themselves. Every manager honours
// it, including those that remember their user: each drops a root whose
// account is listed on load and on each write, so another tab that loaded the
// root before the link cannot write it back. It holds the last
// FORGOTTEN_ACCOUNTS_LIMIT entries: one only matters while a snapshot older
// than the link can still exist. An explicit restore of the root takes its
// account back out.
//
// `signedOut` (optional) records an explicit sign-out (E7): until someone
// signs in again, a reload stays signed out, and `initial: "device"` never
// mints a new device account over it. Kept device keys stay (logout never
// destroys the only key to offline data), and `reopenDeviceAccount()` resumes
// the most recent, `recentDevice` (the account it founded, not the key).
//
// `backendUser` (optional, versioned on its own) remembers the user the app's
// backend signed in, when that is the selection: their account, identity and
// claims, never a credential. At most one of `selected` and `backendUser` is
// set. Older clients ignore the field and drop it on their next write, which
// only costs that device its remembered user.
//
// `tokens` (optional) caches, per root, the last local-first token this
// device minted with it (a 1 h, self-signed JWT for this app's audience), so
// a reload within its first half doesn't sign again (an Ed25519 signature in
// plain JS costs tens of ms of startup). It is a cache: an unreadable entry is
// dropped, a root's entry goes with the root, and older clients drop the
// field on their next write. It never outlives the root's own key in the same
// record, and whoever can read it can read that key, which mints such tokens.
//
// `foundingApp` (optional) is the app id this device's backend named for
// founding device accounts under (`learnFounding`), and `foundings` the app id
// each root's account was founded under, keyed by `foundingKey(root)` (never
// the root itself). A root with no entry founded its account under its
// client's endpoint, as every root did before, and keeps it: its account id
// follows from the namespace, so a root never changes namespace. An older
// client drops both fields on its next write; the default browser store keeps
// a copy beside the record that restores them (see `browserAccountStore`).
interface StoredAccounts {
  format: "jazz-account-selection-v1";
  roots: string[];
  selected: number | null;
  backendUser?: StoredBackendUser;
  forgottenAccounts?: string[];
  signedOut?: true;
  recentDevice?: string;
  tokens?: Record<string, string>;
  foundingApp?: string;
  foundings?: Record<string, string>;
}

/** @internal What a root's `foundings` entry is keyed by: a digest, so the record names no key twice. */
export function foundingKey(root: string): string {
  return bytesToHex(sha256(new TextEncoder().encode(`jazz-account-founding-v1\0${root}`))).slice(
    0,
    32,
  );
}

/**
 * What the app's backend answered when asked which app id to found device
 * accounts under: `answered` false when it couldn't be asked (offline, a
 * network error); `appId` undefined when it names none (an older backend, or
 * a core that founds device accounts under the endpoint only).
 */
export type FoundingAnswer = { answered: false } | { answered: true; appId?: string };
// About 45 bytes an entry: room for every link a long-open tab may outlive.
const FORGOTTEN_ACCOUNTS_LIMIT = 1024;
const BACKEND_USER_FORMAT = "jazz-backend-user-v1";
type StoredBackendUser = RememberedBackendUser & {
  format: typeof BACKEND_USER_FORMAT;
};
function decodeBackendUser(value: unknown): StoredBackendUser | undefined {
  if (value === undefined || value === null) return undefined;
  const user = value as Partial<StoredBackendUser>;
  // Another version's record (a newer bundle in another tab, or one this
  // device rolled back from): the remembered user is a cache, so it is absent.
  if (typeof user.format === "string" && user.format !== BACKEND_USER_FORMAT) return undefined;
  if (
    user.format !== BACKEND_USER_FORMAT ||
    typeof user.account !== "string" ||
    typeof user.identity?.issuer !== "string" ||
    typeof user.identity.subject !== "string" ||
    !user.claims ||
    typeof user.claims !== "object" ||
    Array.isArray(user.claims)
  )
    throw new Error("Invalid persisted account selection");
  return {
    format: BACKEND_USER_FORMAT,
    account: user.account,
    identity: { issuer: user.identity.issuer, subject: user.identity.subject },
    claims: { ...user.claims },
  };
}
/** @internal Whether `value` is a selection this client can read. */
export function readableSelection(value: string): boolean {
  try {
    decode(value);
    return true;
  } catch {
    return false;
  }
}

function decode(value: string | null): StoredAccounts {
  if (value === null) return { format: "jazz-account-selection-v1", roots: [], selected: null };
  const parsed = JSON.parse(value) as StoredAccounts;
  if (
    parsed?.format !== "jazz-account-selection-v1" ||
    !Array.isArray(parsed.roots) ||
    parsed.roots.some((root) => typeof root !== "string") ||
    (parsed.selected !== null &&
      (!Number.isInteger(parsed.selected) ||
        parsed.selected < 0 ||
        parsed.selected >= parsed.roots.length))
  ) {
    throw new Error("Invalid persisted account selection");
  }
  for (const root of parsed.roots) parseAuthSecret(root);
  const forgottenAccounts = parsed.forgottenAccounts;
  if (
    forgottenAccounts !== undefined &&
    (!Array.isArray(forgottenAccounts) ||
      forgottenAccounts.some((account) => typeof account !== "string"))
  )
    throw new Error("Invalid persisted account selection");
  const backendUser = decodeBackendUser(parsed.backendUser);
  if (
    (parsed.signedOut !== undefined && parsed.signedOut !== true) ||
    (parsed.recentDevice !== undefined && typeof parsed.recentDevice !== "string")
  )
    throw new Error("Invalid persisted account selection");
  return {
    format: parsed.format,
    roots: [...parsed.roots],
    // A local selection wins over a remembered user; writers never keep both.
    selected: parsed.selected,
    ...(backendUser && parsed.selected === null ? { backendUser } : {}),
    ...(forgottenAccounts?.length ? { forgottenAccounts: [...forgottenAccounts] } : {}),
    ...(parsed.signedOut && parsed.selected === null ? { signedOut: true as const } : {}),
    ...(parsed.recentDevice ? { recentDevice: parsed.recentDevice } : {}),
    ...decodeTokens(parsed.tokens, parsed.roots),
    ...decodeFoundings(parsed),
  };
}

/** The founding record's readable part (see `StoredAccounts`), for roots the record keeps. */
function decodeFoundings(
  parsed: StoredAccounts,
): Pick<StoredAccounts, "foundingApp" | "foundings"> {
  const app = typeof parsed.foundingApp === "string" ? parsed.foundingApp : undefined;
  const value = parsed.foundings;
  const foundings: Record<string, string> = {};
  if (value && typeof value === "object" && !Array.isArray(value)) {
    const kept = new Set(parsed.roots.map(foundingKey));
    for (const [key, founding] of Object.entries(value as Record<string, unknown>))
      if (typeof founding === "string" && kept.has(key)) foundings[key] = founding;
  }
  return {
    ...(app !== undefined ? { foundingApp: app } : {}),
    ...(Object.keys(foundings).length ? { foundings } : {}),
  };
}

/** The token cache's readable entries, for roots the record keeps. */
function decodeTokens(value: unknown, roots: string[]): { tokens?: Record<string, string> } {
  if (!value || typeof value !== "object" || Array.isArray(value)) return {};
  const tokens: Record<string, string> = {};
  for (const [root, token] of Object.entries(value as Record<string, unknown>))
    if (typeof token === "string" && roots.includes(root)) tokens[root] = token;
  return Object.keys(tokens).length ? { tokens } : {};
}

/**
 * Drop cached tokens of roots the record no longer keeps, expired ones, and
 * ones issued in the future (minted before this device's clock was set back).
 */
function pruneTokens(accounts: StoredAccounts, nowSeconds: number): void {
  if (!accounts.tokens) return;
  for (const [root, token] of Object.entries(accounts.tokens)) {
    const exp = parseJwtPayload(token)?.exp;
    if (
      !accounts.roots.includes(root) ||
      typeof exp !== "number" ||
      exp <= nowSeconds ||
      issuedAt(token) > nowSeconds + TOKEN_CLOCK_SKEW_SECONDS
    )
      delete accounts.tokens[root];
  }
  if (Object.keys(accounts.tokens).length === 0) delete accounts.tokens;
}

function issuedAt(token: string): number {
  const iat = parseJwtPayload(token)?.iat;
  return typeof iat === "number" ? iat : 0;
}

/** The longest a local-first token this device mints lives (`ttlSeconds` of every minter). */
const TOKEN_MAX_LIFETIME_SECONDS = 3600;
/** How far into the future a cached token's `iat` may lie (a clock set back). */
const TOKEN_CLOCK_SKEW_SECONDS = 60;

/**
 * @internal Whether a cached local-first token can stand in for a new one
 * now: the issuer and audience a new one would have, a lifetime no longer
 * than a new one's, issued no later than now, and at least half its lifetime
 * left. The half matters: the account context renews a token at 80% of its
 * remaining life, so a renewal never gets the token back, and a reused token
 * is never older than half an hour.
 */
export function reusableLocalFirstToken(
  token: string,
  audience: string,
  nowSeconds: number,
): boolean {
  const claims = parseJwtPayload(token);
  if (!claims) return false;
  const { iss, aud, iat, exp, sub } = claims as Record<string, unknown>;
  if (iss !== "urn:jazz:local-first" || typeof sub !== "string") return false;
  if (aud !== accountAppId(audience)) return false;
  if (typeof iat !== "number" || typeof exp !== "number") return false;
  const lifetime = exp - iat;
  if (lifetime <= 0 || lifetime > TOKEN_MAX_LIFETIME_SECONDS) return false;
  if (iat > nowSeconds + TOKEN_CLOCK_SKEW_SECONDS) return false;
  // A composite token kept from another load lacks the Ed25519 twin its
  // runtime opens with: mint a new pair.
  if (!hasAuthorToken(token)) return false;
  // An Ed25519 token kept from before its identity published: sign in with the new key.
  if (tokenMechanism(token) === "ed25519" && isMarkedPublished(audience, sub)) return false;
  return exp - nowSeconds >= lifetime / 2;
}

const automaticInitializers = new WeakMap<
  AccountManager<JWTAuth>,
  () => Promise<AccountHandle | undefined>
>();
const keptKeyReaders = new WeakMap<
  AccountManager<JWTAuth>,
  { latest(): Promise<string | undefined>; known(): string | undefined }
>();

/**
 * @internal The key of the device account this device keeps that signed in
 * most recently, from the store as it is now (`latest`), or as this manager
 * last saw it (`known`, for a synchronous export). `undefined` when the
 * device keeps none (`clearOnSignOut` forgets a signed-out one).
 */
export function keptDeviceKey(accounts: AccountManager<JWTAuth>) {
  const reader = keptKeyReaders.get(accounts);
  if (!reader) throw new Error("Jazz can't read this device's kept device accounts");
  return reader;
}
const forgottenReaders = new WeakMap<
  AccountManager<JWTAuth>,
  (account: string) => Promise<boolean>
>();

/**
 * @internal Whether the store `accounts` keeps tombstones `account` (see
 * `forgottenAccounts`): a manager that doesn't remember its backend user
 * (`clearOnSignOut`) linked this guest to a user, so the account is theirs
 * now. A guest another tab still holds in memory is then that user's
 * account, and signs out as they do.
 */
export async function accountForgotten(
  accounts: AccountManager<JWTAuth>,
  account: string,
): Promise<boolean> {
  return (await forgottenReaders.get(accounts)?.(account)) ?? false;
}

const keepNextSignedOutKey = new WeakSet<AccountManager<JWTAuth>>();

/**
 * @internal The next sign-out of `accounts` keeps the device account's key,
 * even with `clearOnSignOut`: another tab still has its store open (its
 * wipe was held off), so that tab, the last out, decides. Its own sign-out
 * forgets the key; if it closes instead, the key and the data stay.
 */
export function keepDeviceKeyOnSignOut(accounts: AccountManager<JWTAuth>): void {
  keepNextSignedOutKey.add(accounts);
}

const deviceAccountForgetters = new WeakMap<
  AccountManager<JWTAuth>,
  (account: string) => Promise<void>
>();

/**
 * @internal Forget device account `account`'s key on this device now, as
 * `clearOnSignOut` does on sign-out: nothing here reopens it
 * (`reopenDeviceAccount()`), and other tabs see it tombstoned. For
 * `signOut({ discardUnsynced })`, which wiped its data. A manager without
 * a kept store has nothing to forget.
 */
export async function forgetDeviceAccount(
  accounts: AccountManager<JWTAuth>,
  account: string,
): Promise<void> {
  await deviceAccountForgetters.get(accounts)?.(account);
}

const restoredFoundingPrimers = new WeakMap<
  AccountManager<JWTAuth>,
  (root: string) => Promise<void>
>();
/**
 * @internal Before restoring a device key this device doesn't keep (a backup,
 * another browser's key), learn where its account was founded, so restoring
 * it opens that account rather than one under this device's default. Throws
 * `device_account_restore_needs_backend` while the backend can't say.
 */
export async function primeRestoredFounding(
  accounts: AccountManager<JWTAuth>,
  root: string,
): Promise<void> {
  await restoredFoundingPrimers.get(accounts)?.(root);
}
const foundingAppReaders = new WeakMap<AccountManager<JWTAuth>, () => string | undefined>();
/**
 * @internal The app id the backend named for founding device accounts under,
 * as far as this manager knows (see `StoredAccounts.foundingApp`).
 */
export function deviceFoundingApp(accounts: AccountManager<JWTAuth>): string | undefined {
  return foundingAppReaders.get(accounts)?.();
}
const keptAccountReaders = new WeakMap<
  AccountManager<JWTAuth>,
  (account: string) => Promise<boolean>
>();

/**
 * @internal Whether the store `accounts` keeps still holds the key of the
 * device account `account` (as stored now, not as this manager last saw it):
 * while it does, that account can be opened again, so its local data is kept.
 */
export async function storedKeepsDeviceAccount(
  accounts: AccountManager<JWTAuth>,
  account: string,
): Promise<boolean> {
  const read = keptAccountReaders.get(accounts);
  if (!read) throw new Error("Jazz can't read this device's account store");
  return read(account);
}

/**
 * @internal Select and adopt one durable root for automatic first startup
 * (`initial: "device"`). A new device account is minted only when the device
 * keeps no device key and no one explicitly signed out; otherwise the session
 * starts signed out (`undefined`), and `reopenDeviceAccount()` resumes a kept one.
 */
export async function ensureAutomaticLocalFirst(
  accounts: AccountManager<JWTAuth>,
): Promise<AccountHandle | undefined> {
  const selected = accounts.getLoggedIn();
  if (selected) return selected;
  return automaticInitializers.get(accounts)?.() ?? accounts.createLocalFirst();
}

/** @internal Hosts load native crypto first; all selection semantics stay shared. */
export async function prepareAccountManager(options: {
  appId: string;
  registry: string;
  store: AccountStore;
  mintToken(secret: string, audience: string): string;
  /** Publish a root's post-quantum key before it signs in (see `localFirstFactory`). */
  publish?(secret: string): Promise<void>;
  generateSecret?(): string;
  fetch?: typeof fetch;
  bearer?: AppBearer;
  backend?: BackendAccountHost;
  /**
   * Remember the user the backend signed in, so a reload reopens them before
   * the backend answers (default). Off for `clearOnSignOut`: on a shared
   * device the next person must not open the previous user's account while
   * the backend is unreachable. A record already stored is then dropped.
   */
  rememberBackendUser?: boolean;
  /**
   * Ask the app's backend which app id to found device accounts under
   * (`learnFounding`), for a client whose `appId` is its endpoint scope: a
   * new root founds its account under the id it names, and states it beside
   * its proof. Asked only while this device knows none; a device with no root
   * yet waits for the answer. `required` (an app that encrypts): such a
   * device keeps asking until the backend answers, since an account founded
   * under the endpoint can't hold its keys.
   */
  founding?: {
    learn(): Promise<FoundingAnswer>;
    required?: boolean;
    /** Learn it before a backend sign-in (false where this host can't sign in). */
    beforeSignIn?: boolean;
    /**
     * How long a `required` first run waits for the backend before it fails
     * (`device_account_founding_needs_backend`), warning on each failed
     * attempt, and the backend it names. Unset (a browser): it waits until
     * online, however long.
     */
    deadline?: { ms: number; backend: string };
    /**
     * Where the account of the key that signed `proof` (a token for this
     * client's audience) was founded, as the backend's core knows it: under
     * the app id (`appId`), under the endpoint, null for a key it doesn't
     * know; undefined when it can't say.
     */
    locate?(proof: string): Promise<
      | {
          appId?: string;
          founded: "app" | "endpoint" | null;
          /** Not the core's word: a backend that names no app id (or 404s). */
          inferred?: true;
        }
      | undefined
    >;
  };
}) {
  const remembers = options.rememberBackendUser ?? true;
  const stored = decode(await options.store.read());
  // The founding namespaces this manager knows of (see `StoredAccounts`):
  // the record's and every later read's, so a root keeps the one it was
  // founded under whichever tab founded it.
  const knownFoundings = new Map<string, string>(Object.entries(stored.foundings ?? {}));
  const knownRoots = new Set(stored.roots);
  let foundingApp = stored.foundingApp;
  const noteFoundings = (latest: StoredAccounts) => {
    for (const root of latest.roots) knownRoots.add(root);
    for (const [key, founding] of Object.entries(latest.foundings ?? {}))
      if (!knownFoundings.has(key)) knownFoundings.set(key, founding);
    foundingApp ??= latest.foundingApp;
  };
  /** Write the foundings this manager knows of into `latest`, for the roots it keeps. */
  const writeFoundings = (latest: StoredAccounts) => {
    noteFoundings(latest);
    const foundings: Record<string, string> = {};
    for (const root of latest.roots) {
      const key = foundingKey(root);
      const founding = knownFoundings.get(key);
      if (founding !== undefined) foundings[key] = founding;
    }
    if (Object.keys(foundings).length) latest.foundings = foundings;
    else delete latest.foundings;
    if (foundingApp !== undefined) latest.foundingApp = foundingApp;
  };
  /**
   * The app id a new root founds its account under: the one the backend
   * named, recorded for the root; undefined (the endpoint) while none is known.
   */
  const foundNew = (root: string): string | undefined => {
    knownRoots.add(root);
    if (foundingApp !== undefined) knownFoundings.set(foundingKey(root), foundingApp);
    return foundingApp;
  };
  /** The app id `root` founded its account under, or undefined for its endpoint. */
  const foundingOf = (root: string): string | undefined =>
    knownFoundings.get(foundingKey(root)) ?? (knownRoots.has(root) ? undefined : foundNew(root));
  if (!remembers) delete stored.backendUser;
  pruneTokens(stored, Date.now() / 1000);
  // Each root's token for this app, minted at most once while it may be
  // reused (see `reusableLocalFirstToken`): restoring a root, the account it
  // founded and every connection's token all take it from here, and so does
  // the next load, from the store.
  const tokens = new Map<string, string>(Object.entries(stored.tokens ?? {}));
  const unsavedTokens = new Set<string>();
  let writes = Promise.resolve();
  // Token writes have a chain of their own: a failed one is a cache miss on
  // the next load, never a selection that didn't land.
  let tokenWrites = Promise.resolve();
  const mintToken = (root: string, audience: string, request?: { fresh?: boolean }): string => {
    if (audience !== options.appId) return options.mintToken(root, audience);
    const now = Date.now() / 1000;
    const kept = request?.fresh ? undefined : tokens.get(root);
    if (kept !== undefined && reusableLocalFirstToken(kept, audience, now)) return kept;
    const token = options.mintToken(root, audience);
    if (!reusableLocalFirstToken(token, audience, now)) return token;
    tokens.set(root, token);
    if (unsavedTokens.size === 0) queueMicrotask(saveTokens);
    unsavedTokens.add(root);
    return token;
  };
  // Every token minted in one turn, in one write. Only to roots the record
  // still keeps: a root forgotten meanwhile takes its token with it.
  const saveTokens = () => {
    const minted = [...unsavedTokens].map((root) => [root, tokens.get(root)!] as const);
    unsavedTokens.clear();
    // After the selection writes queued so far: a new root lands with them.
    tokenWrites = Promise.all([tokenWrites, writes.catch(() => {})])
      .then(() =>
        options.store.update((current) => {
          const latest = decode(current);
          dropForgotten(latest);
          for (const [root, token] of minted) {
            if (!latest.roots.includes(root)) continue;
            // Another tab's token for the same root, issued later, stays.
            const other = latest.tokens?.[root];
            if (
              other !== undefined &&
              reusableLocalFirstToken(other, options.appId, Date.now() / 1000) &&
              issuedAt(other) >= issuedAt(token)
            )
              continue;
            (latest.tokens ??= {})[root] = token;
          }
          pruneTokens(latest, Date.now() / 1000);
          writeFoundings(latest);
          return JSON.stringify(latest);
        }),
      )
      .catch(() => {});
  };
  /** The account a local-first root founds, as `localFirstFactory` derives it. */
  const rootAccounts = new Map<string, string | undefined>();
  const rootAccount = (root: string): string | undefined => {
    if (rootAccounts.has(root)) return rootAccounts.get(root);
    const subject = parseJwtPayload(mintToken(root, options.appId))?.sub;
    const account =
      typeof subject === "string"
        ? localFirstAccountId(knownFoundings.get(foundingKey(root)) ?? options.appId, subject)
        : undefined;
    rootAccounts.set(root, account);
    return account;
  };
  /** Drop every root a tombstone names, keeping the selection only if it survives. */
  const dropForgotten = (accounts: StoredAccounts) => {
    // A root's account follows from its founding: know the record's first.
    noteFoundings(accounts);
    const tombstone = new Set(accounts.forgottenAccounts ?? []);
    if (tombstone.size === 0) return;
    const selected = accounts.selected === null ? null : accounts.roots[accounts.selected]!;
    accounts.roots = accounts.roots.filter((root) => {
      const account = rootAccount(root);
      return account === undefined || !tombstone.has(account);
    });
    const index = selected === null ? -1 : accounts.roots.indexOf(selected);
    accounts.selected = index < 0 ? null : index;
    // A forgotten root's cached token goes with it.
    pruneTokens(accounts, Date.now() / 1000);
  };
  // A root written back by an older snapshot (or an older bundle) is not reopened.
  dropForgotten(stored);
  // Tombstone changes this manager made, applied to the latest value on every
  // write until one lands. Only this manager's own changes: a tombstone loaded
  // from the store is never written back over another manager's restore.
  const forgetting = new Set<string>();
  const unforgetting = new Set<string>();
  let adoptingSecret: string | undefined;
  // The selection restored at construction came from the filtered store, like
  // an adoption: retaining it must not take its account off the tombstone.
  const startupSecret = stored.selected === null ? undefined : stored.roots[stored.selected];
  let restoringStartup = startupSecret !== undefined;
  // The device account whose sign-out began (`signOutRequested`) and hasn't
  // finished: the record already says signed out, so this is how the
  // sign-out, once it finishes, finds the root `clearOnSignOut` forgets.
  let signingOutRoot: string | undefined;
  const save = () => {
    const roots = [...stored.roots];
    const selected = stored.selected === null ? null : stored.roots[stored.selected]!;
    const backendUser = stored.backendUser;
    const signedOut = stored.signedOut;
    const recentDevice = stored.recentDevice;
    const forgets = [...forgetting];
    const unforgets = [...unforgetting];
    // Serialize snapshots even for an asynchronous native secure store. A
    // rejected save does not prevent a later explicit selection from retrying.
    writes = writes
      .catch(() => {})
      .then(() =>
        options.store.update((current) => {
          const latest = decode(current);
          // Independent managers may have discovered roots since we loaded. Never
          // replace their key inventory with this manager's older snapshot.
          for (const root of roots) if (!latest.roots.includes(root)) latest.roots.push(root);
          latest.selected = selected === null ? null : latest.roots.indexOf(selected);
          const tombstone = (latest.forgottenAccounts ?? []).filter(
            (account) => !forgets.includes(account) && !unforgets.includes(account),
          );
          tombstone.push(...forgets);
          latest.forgottenAccounts = tombstone.slice(-FORGOTTEN_ACCOUNTS_LIMIT);
          dropForgotten(latest);
          if (latest.forgottenAccounts.length === 0) delete latest.forgottenAccounts;
          if (backendUser && selected === null) latest.backendUser = backendUser;
          else delete latest.backendUser;
          if (signedOut && selected === null && !backendUser) latest.signedOut = true;
          else delete latest.signedOut;
          if (recentDevice) latest.recentDevice = recentDevice;
          else delete latest.recentDevice;
          // Older versions kept an external account's assignment here.
          delete (latest as { assignment?: unknown }).assignment;
          writeFoundings(latest);
          return JSON.stringify(latest);
        }),
      )
      .then(() => {
        // Landed: later writes need not repeat these, and must not re-apply
        // them over another manager's newer change.
        for (const account of forgets) forgetting.delete(account);
        for (const account of unforgets) unforgetting.delete(account);
      });
    void writes.catch(() => {});
    return writes;
  };
  let learningOnce: Promise<boolean> | undefined;
  const manager = createAccountManagerWithRuntime({
    registry: options.registry,
    fetch: options.fetch,
    bearer: options.bearer,
    backend: options.backend,
    restoredLocalFirstSecret: startupSecret,
    restoredBackendUser: stored.backendUser,
    foundingApp: () => foundingApp,
    // A user the backend signs in encrypts under the app id: learn it first
    // on a device that hasn't (one attempt; the sign-in needs the backend).
    foundingReady: async () => {
      if (!options.founding?.beforeSignIn || foundingApp !== undefined) return;
      learningOnce ??= learnOnce(options.founding).finally(() => {
        learningOnce = undefined;
      });
      // No answer (a backend that names none is an answer: no warning).
      if (!(await learningOnce))
        console.warn(
          "jazz: couldn't learn the app's id from its backend before signing in, so this session encrypts under the endpoint's domain; the next session that learns it uses the app's id, and shows as a new device",
        );
    },
    selectionDurability: {
      signOutRequested(account) {
        const root = stored.selected === null ? undefined : stored.roots[stored.selected];
        const ownRoot = root !== undefined && rootAccount(root) === account.id;
        if (!ownRoot && stored.backendUser?.account !== account.id) return;
        // Signed out as of now, across reloads, even if the client can't
        // close yet (writes that can't upload): a reload opens no one, and
        // the account's key and writes stay on this device for its next
        // sign-in. The session goes on in this tab until the sign-out
        // finishes or is retried.
        if (ownRoot) signingOutRoot = root;
        stored.selected = null;
        delete stored.backendUser;
        stored.signedOut = true;
        return save().catch((error) => manager.reportPersistenceError(error));
      },
      selectionChanged(next) {
        const signingOut = signingOutRoot;
        signingOutRoot = undefined;
        // Creating/restoring a local handle already queued its root and selection.
        if (next?.identity.issuer === "urn:jazz:local-first") {
          keepNextSignedOutKey.delete(manager);
          delete stored.backendUser;
          delete stored.signedOut;
          return;
        }
        if (next === undefined) {
          // A sign-out: it lasts across reloads until someone signs in.
          stored.signedOut = true;
          // `clearOnSignOut` forgets the device account's key with it, so
          // nothing on this device reopens it (its local data is wiped too).
          const signedOutRoot =
            stored.selected === null ? signingOut : stored.roots[stored.selected];
          const account = signedOutRoot === undefined ? undefined : rootAccount(signedOutRoot);
          // Unless another tab still has the account's store open: the last
          // tab out decides (`keepDeviceKeyOnSignOut`).
          const keep = keepNextSignedOutKey.has(manager);
          keepNextSignedOutKey.delete(manager);
          if (!remembers && !keep && account !== undefined) {
            unforgetting.delete(account);
            forgetting.add(account);
            const index = stored.roots.indexOf(signedOutRoot!);
            if (index >= 0) stored.roots.splice(index, 1);
            if (stored.recentDevice === account) delete stored.recentDevice;
          }
          stored.selected = null;
          delete stored.backendUser;
          void save().catch((error) => manager.reportPersistenceError(error));
          return;
        }
        keepNextSignedOutKey.delete(manager);
        delete stored.signedOut;
        // A guest linked to this user (their sign-up): with no remembered
        // user, nothing on the device may reopen them, so forget the root.
        const guest = stored.selected === null ? undefined : stored.roots[stored.selected];
        if (!remembers && next && guest !== undefined && rootAccount(guest) === next.id) {
          unforgetting.delete(next.id);
          forgetting.add(next.id);
          stored.roots.splice(stored.selected!, 1);
        }
        stored.selected = null;
        // A user the backend signed in is remembered without any credential,
        // so a reload reopens their account. Other accounts (the Node host's
        // own) are never serialized here.
        const remembered = remembers && next ? rememberBackendUser(next) : undefined;
        if (remembered) stored.backendUser = { format: BACKEND_USER_FORMAT, ...remembered };
        else delete stored.backendUser;
        // Construction does not publish a selection, and this promise callback runs
        // only after the factory has returned and assigned manager.
        void save().catch((error) => manager.reportPersistenceError(error));
      },
      settle: (retry) => (retry ? writes.catch(() => save()) : writes),
    },
    localFirst: localFirstFactory({
      appId: options.appId,
      mintToken,
      ...(options.publish ? { publish: options.publish } : {}),
      founding: { of: foundingOf, create: foundNew },
      generateSecret: options.generateSecret,
      isSecretRetained: async (secret) => {
        const latest = decode(await options.store.read());
        dropForgotten(latest);
        return latest.roots.includes(secret);
      },
      retainSecret(secret) {
        // Selected again (the app restores it): kept like any other root.
        // An adopted or startup root came from the filtered store, so it was
        // not forgotten; only an explicit restore takes an account back out.
        const fromStore =
          adoptingSecret === secret || (restoringStartup && startupSecret === secret);
        restoringStartup = false;
        const account = fromStore ? undefined : rootAccount(secret);
        if (account !== undefined) {
          forgetting.delete(account);
          unforgetting.add(account);
        }
        let index = stored.roots.indexOf(secret);
        if (index < 0) index = stored.roots.push(secret) - 1;
        stored.selected = index;
        delete stored.backendUser;
        delete stored.signedOut;
        const founded = rootAccount(secret);
        if (founded !== undefined) stored.recentDevice = founded;
        // Suppress only the one retention callback caused by adoption. Any
        // re-entrant explicit selection must retain and persist normally.
        if (adoptingSecret !== secret) return save();
        adoptingSecret = undefined;
      },
    }),
  });
  restoringStartup = false;
  deviceAccountForgetters.set(manager, (account) => {
    unforgetting.delete(account);
    forgetting.add(account);
    const index = stored.roots.findIndex((root) => rootAccount(root) === account);
    if (index >= 0) {
      if (stored.selected === index) stored.selected = null;
      else if (stored.selected !== null && stored.selected > index) stored.selected--;
      stored.roots.splice(index, 1);
    }
    if (stored.recentDevice === account) delete stored.recentDevice;
    return save();
  });
  foundingAppReaders.set(manager, () => foundingApp);
  restoredFoundingPrimers.set(manager, async (root) => {
    const locate = options.founding?.locate;
    if (!locate || knownRoots.has(root) || knownFoundings.has(foundingKey(root))) return;
    // Publish first, so a published account's lookup proves it with its
    // composite key: under a stage that refuses its Ed25519 key, an Ed25519
    // proof would be refused (426) and the restore with it. A backend from
    // before published keys, or one that can't be reached, leaves Ed25519.
    await options.publish?.(root);
    // A fresh proof by the key itself: the backend answers only its holder.
    const proof = options.mintToken(root, options.appId);
    let located = await locate(proof).catch(() => undefined);
    // A composite proof the backend refused: this device's published mark
    // may be stale (a core that lost the key). Drop it, publish again, and
    // ask once more.
    if (!located && options.publish && renewsAfterRefusal(proof, "invalid")) {
      await options.publish(root);
      located = await locate(options.mintToken(root, options.appId)).catch(() => undefined);
    }
    if (knownRoots.has(root) || knownFoundings.has(foundingKey(root))) return;
    // Not located (offline, or no answer): restoring it now would bind it to
    // a namespace it may not have, for good. Refused until the backend says.
    // An app that encrypts can't take a backend's silence for the endpoint:
    // a misrouted proxy (404) would bind an account its core refuses.
    if (!located || (located.inferred && options.founding?.required))
      throw new AccountAuthError(
        "device_account_restore_needs_backend",
        undefined,
        "restoreDeviceAccount(key): this device doesn't keep that key, and the app's backend couldn't say which account it opens. Try again online.",
      );
    if (located.appId !== undefined) foundingApp ??= located.appId;
    if (located.founded === "app" && located.appId !== undefined) {
      knownFoundings.set(foundingKey(root), located.appId);
      knownRoots.add(root);
    } else if (located.founded === "endpoint") {
      // Founded under the endpoint (before its browser learned the app's id).
      knownRoots.add(root);
    }
    // null: a key the core doesn't know yet founds as a new one does.
  });
  if (options.founding && foundingApp === undefined) {
    const learning = learnFounding(options.founding);
    // A device founding its first account waits for the answer; any other
    // learns it for its next new root.
    if (stored.roots.length === 0 && !stored.signedOut) await learning;
    else void learning;
  }
  forgottenReaders.set(manager, async (account) =>
    (decode(await options.store.read()).forgottenAccounts ?? []).includes(account),
  );
  const keptKey = (accounts: StoredAccounts): string | undefined => {
    const kept = { ...accounts, roots: [...accounts.roots] };
    dropForgotten(kept);
    return kept.roots.find((root) => rootAccount(root) === kept.recentDevice) ?? kept.roots.at(-1);
  };
  keptKeyReaders.set(manager, {
    latest: async () => keptKey(decode(await options.store.read())),
    known: () => keptKey(stored),
  });
  keptAccountReaders.set(manager, async (account) => {
    const latest = decode(await options.store.read());
    dropForgotten(latest);
    return latest.roots.some((root) => rootAccount(root) === account);
  });
  const superseded = async (): Promise<never> => {
    stored.selected = null;
    await save();
    throw new Error("Automatic device account startup was superseded");
  };
  automaticInitializers.set(manager, async () => {
    let changed = false;
    let previous = manager.getSnapshot();
    const unsubscribe = manager.subscribe(() => {
      const next = manager.getSnapshot();
      // An error-only publish (e.g. reportPersistenceError) leaves the selection
      // intact; every other publish (select, logout, operation) supersedes.
      const errorOnly =
        next.error !== undefined &&
        next.account === previous.account &&
        next.pending === previous.pending;
      previous = next;
      if (!errorOnly) changed = true;
    });
    try {
      // Generate outside the transform because transactional hosts may retry it.
      const candidate = options.generateSecret?.() ?? generateAuthSecret();
      parseAuthSecret(candidate);
      let winner: string | undefined;
      writes = writes
        .catch(() => {})
        .then(() =>
          options.store.update((current) => {
            const latest = decode(current);
            dropForgotten(latest);
            const selected = latest.selected === null ? undefined : latest.roots[latest.selected];
            if (selected !== undefined) {
              winner = selected;
            } else if (!latest.signedOut && latest.roots.length === 0) {
              // A device no one used yet: start it with a new device account.
              latest.selected = latest.roots.push(candidate) - 1;
              noteFoundings(latest);
              knownRoots.delete(candidate);
              foundNew(candidate);
              winner = candidate;
            } else {
              // Signed out on purpose, or it keeps a device account to
              // reopen (`reopenDeviceAccount()`): start signed out.
              winner = undefined;
            }
            writeFoundings(latest);
            return JSON.stringify(latest);
          }),
        );
      await writes;
      if (changed) return manager.getLoggedIn() ?? (await superseded());
      if (winner === undefined) return undefined;
      // Adoption only hydrates the manager; suppress its one retention callback.
      adoptingSecret = winner;
      try {
        manager.restoreLocalFirst(winner);
      } finally {
        if (adoptingSecret === winner) adoptingSecret = undefined;
      }
      return manager.getLoggedIn() ?? (await superseded());
    } finally {
      unsubscribe();
    }
  });
  await writes;
  return manager;

  /**
   * Ask the backend which app id to found device accounts under, and keep
   * the answer. An app that requires one asks again (with backoff, and when
   * the browser says it is online) while this device founded nothing yet.
   */
  /** Ask the backend once and keep its answer; whether it answered. */
  async function learnOnce(founding: NonNullable<typeof options.founding>): Promise<boolean> {
    const answer: FoundingAnswer = await founding
      .learn()
      .catch((): FoundingAnswer => ({ answered: false }));
    if (!answer.answered) return false;
    if (answer.appId !== undefined && answer.appId !== foundingApp) {
      foundingApp = answer.appId;
      writes = writes
        .catch(() => {})
        .then(() =>
          options.store.update((current) => {
            const latest = decode(current);
            writeFoundings(latest);
            return JSON.stringify(latest);
          }),
        );
      await writes.catch(() => {});
    }
    return true;
  }

  async function learnFounding(founding: NonNullable<typeof options.founding>): Promise<void> {
    const started = Date.now();
    for (let delay = 1000; ; delay = Math.min(delay * 2, 30_000)) {
      if (await learnOnce(founding)) return;
      // Only a device about to found its first account waits: one signed out
      // on purpose (a shared device) founds none until someone asks.
      if (
        !founding.required ||
        foundingApp !== undefined ||
        knownRoots.size > 0 ||
        stored.signedOut
      )
        return;
      const deadline = founding.deadline;
      if (deadline) {
        const left = deadline.ms - (Date.now() - started);
        if (left <= 0)
          throw new AccountAuthError(
            "device_account_founding_needs_backend",
            undefined,
            `This app encrypts, and its first device account is founded under the app id its backend names, but the backend at ${deadline.backend} didn't answer within ${Math.round(deadline.ms / 1000)} s. Check that it's reachable, or pass appId.`,
          );
        console.warn(
          `jazz: waiting for the app's backend at ${deadline.backend} to name its app id before founding this device account (it didn't answer); retrying for up to ${Math.ceil(left / 1000)} s more`,
        );
        await onlineOrAfter(Math.min(delay, left));
        continue;
      }
      await onlineOrAfter(delay);
    }
  }
}

/** Resolves after `ms`, or sooner when the browser says it is back online. */
function onlineOrAfter(ms: number): Promise<void> {
  return new Promise((resolve) => {
    const target = globalThis as {
      addEventListener?: (type: string, listener: () => void) => void;
      removeEventListener?: (type: string, listener: () => void) => void;
    };
    const done = () => {
      clearTimeout(timer);
      target.removeEventListener?.("online", done);
      resolve();
    };
    const timer = setTimeout(done, ms);
    target.addEventListener?.("online", done);
  });
}
