import {
  identityOf,
  normalizeAudience,
  signChallenge,
  signToken,
} from "../local-first-auth/identity.js";
import {
  COMPOSITE_PROOF_MECHANISM,
  signCompositeChallenge,
  signCompositeToken,
  signKeyPublication,
  tokenMechanism,
} from "../local-first-auth/composite.js";

/**
 * Post-quantum sign-in: a client publishes its identity's composite key once,
 * and mints composite tokens after a 200. Anything else leaves it on Ed25519,
 * unmarked, to try again at the next sign-in.
 */

/** The core requires post-quantum sign-in and this account can't give it: the app must update. */
export class DeviceAccountUpdateRequiredError extends Error {
  readonly code = "post_quantum_required";
  constructor() {
    super(
      "This app's server requires post-quantum sign-in for this device account. Update the app.",
    );
    this.name = "DeviceAccountUpdateRequiredError";
  }
}

// Marks that an identity's composite key is published on a server, in
// localStorage as `jazz-device-account-published:<registry>|<normalized
// audience>|<subject>` = "1". Only a cache, safe to lose: without it the
// client publishes again (the same key is a no-op that answers the same
// account) and marks it again. Keyed by the server's registry URL, so a
// staging and a production server of one app id don't share it.
const MARK_PREFIX = "jazz-device-account-published:";
/** Stored marks this process has read or written, by `markKey`. */
const published = new Set<string>();
/**
 * Whether the identity signs in with its composite key, by `<normalized
 * audience>|<subject>`: what the last publish check for it decided (see
 * `publishBeforeSignIn`, which every sign-in runs before it mints).
 */
const signsInComposite = new Map<string, boolean>();
/** Identities that got one more publish after a 426 (see `renewsAfterRefusal`). */
const retriedAfterRefusal = new Set<string>();

function identityKey(audience: string, subject: string): string {
  return `${normalizeAudience(audience)}|${subject}`;
}

/** Keyed by the server and the audience's normalized form, so an endpoint and its app id match as tokens do. */
function markKey(registry: string, audience: string, subject: string): string {
  return `${MARK_PREFIX}${registry.replace(/\/$/, "")}|${identityKey(audience, subject)}`;
}

function storage(): Storage | undefined {
  try {
    return typeof localStorage === "undefined" ? undefined : localStorage;
  } catch {
    return undefined;
  }
}

/** Whether `subject` signs in with its composite key for tokens of `audience`, as its last publish check decided. */
export function isMarkedPublished(audience: string, subject: string): boolean {
  return signsInComposite.get(identityKey(audience, subject)) === true;
}

function storedMark(registry: string, audience: string, subject: string): boolean {
  const key = markKey(registry, audience, subject);
  if (published.has(key)) return true;
  try {
    if (storage()?.getItem(key) === "1") {
      published.add(key);
      return true;
    }
  } catch {
    // Storage refused: a missing mark only means one more (idempotent) publish.
  }
  return false;
}

function markPublished(registry: string, audience: string, subject: string): void {
  const key = markKey(registry, audience, subject);
  published.add(key);
  signsInComposite.set(identityKey(audience, subject), true);
  try {
    storage()?.setItem(key, "1");
  } catch {
    // As above.
  }
}

/**
 * Drop every mark of `subject`, on every server: its next sign-in publishes
 * again. For a composite token the server refused: the server may have lost
 * the key (a reset or restored core, a re-imported app), and a stale mark
 * would otherwise refuse the account for good.
 */
function forgetPublished(subject: string): void {
  const suffix = `|${subject}`;
  for (const key of [...published]) if (key.endsWith(suffix)) published.delete(key);
  for (const key of [...signsInComposite.keys()])
    if (key.endsWith(suffix)) signsInComposite.delete(key);
  try {
    const store = storage();
    if (!store) return;
    const stale: string[] = [];
    for (let i = 0; i < store.length; i++) {
      const key = store.key(i);
      if (key?.startsWith(MARK_PREFIX) && key.endsWith(suffix)) stale.push(key);
    }
    for (const key of stale) store.removeItem(key);
  } catch {
    // As above.
  }
}

/**
 * @internal After the server refused `token`: whether a new token can still
 * fix it, beyond what `isRenewableAuthFailure` says.
 *
 * - A composite token refused as `invalid` drops the identity's marks, so the
 *   renewal publishes again (and signs in with Ed25519 if that fails).
 * - An Ed25519 token refused with `update_required` (a publish that failed
 *   or timed out, then a stage that needs the composite key) renews once
 *   more: that renewal publishes again and, after a 200, signs in with the
 *   composite key. A second `update_required` before a publish succeeds is
 *   final.
 */
export function renewsAfterRefusal(token: string | undefined, reason: string): boolean {
  if (token === undefined) return false;
  const claims = parseClaims(token);
  if (claims?.iss !== "urn:jazz:local-first" || typeof claims.sub !== "string") return false;
  const composite = tokenMechanism(token) === COMPOSITE_PROOF_MECHANISM;
  if (composite && reason === "invalid") {
    forgetPublished(claims.sub);
    return true;
  }
  if (!composite && reason === "update_required" && !retriedAfterRefusal.has(claims.sub)) {
    retriedAfterRefusal.add(claims.sub);
    return true;
  }
  return false;
}

function parseClaims(token: string): { iss?: unknown; sub?: unknown } | undefined {
  try {
    const part = token.split(".")[1];
    if (!part) return undefined;
    const json = atob(part.replace(/-/g, "+").replace(/_/g, "/"));
    return JSON.parse(json) as { iss?: unknown; sub?: unknown };
  } catch {
    return undefined;
  }
}

/** @internal For tests: forget every mark this process holds. */
export function forgetPublishedMarks(): void {
  published.clear();
  signsInComposite.clear();
  retriedAfterRefusal.clear();
  withoutPublish.clear();
}

/** Whether tokens `secret` mints for `audience` are the composite kind. */
export function signsInWithComposite(secret: string, audience: string): boolean {
  return isMarkedPublished(audience, identityOf(secret).subject);
}

/** A composite token's Ed25519 twin, for the client's own runtime (see `authorTokenFor`). */
const authorTokens = new Map<string, string>();
const MAX_AUTHOR_TOKENS = 64;

/** Composite once the identity is marked published for `audience`, else Ed25519. */
export function mintSignInToken(
  secret: string,
  options: { audience: string; ttlSeconds: number; now?: number },
): string {
  const now = options.now ?? Math.floor(Date.now() / 1000);
  const ed25519 = signToken(secret, { ...options, now });
  if (!isMarkedPublished(options.audience, identityOf(secret).subject)) return ed25519;
  return withAuthorToken(signCompositeToken(secret, { ...options, now }), ed25519);
}

/**
 * Keep `ed25519` as `composite`'s author twin (see {@link authorTokenFor}),
 * for a host that mints both itself (React Native's native relay).
 */
export function withAuthorToken(composite: string, ed25519: string): string {
  if (authorTokens.size >= MAX_AUTHOR_TOKENS) {
    authorTokens.delete(authorTokens.keys().next().value!);
  }
  authorTokens.set(composite, ed25519);
  return composite;
}

/**
 * The token a client hands its own runtime as its author proof. That runtime
 * has no registry to look a published key up in, so it is always Ed25519:
 * a composite sign-in token's twin, minted with it.
 */
export function authorTokenFor(token: string): string {
  return authorTokens.get(token) ?? token;
}

/** Whether a client still holds `token`'s author twin, so its runtime can be opened with it. */
export function hasAuthorToken(token: string): boolean {
  return tokenMechanism(token) === COMPOSITE_PROOF_MECHANISM ? authorTokens.has(token) : true;
}

/**
 * A link challenge proof by the key `token` signs in with: the composite key
 * for a composite token (the identity published it), else Ed25519.
 */
export function signLinkChallenge(secret: string, challenge: string, token?: string): string {
  return token !== undefined && tokenMechanism(token) === COMPOSITE_PROOF_MECHANISM
    ? signCompositeChallenge(secret, challenge)
    : signChallenge(secret, challenge);
}

const inFlight = new Map<string, Promise<void>>();
/** Backends that answered 404: from before published keys, not asked again in this process. */
const withoutPublish = new Set<string>();
/** How long a sign-in waits for its publish before it goes ahead on Ed25519. */
const PUBLISH_TIMEOUT_MS = 5_000;

/**
 * Publish `secret`'s composite key unless already marked for `audience`.
 * `registry` is `<server>/apps/<scope>/accounts`. Rejects only with
 * {@link DeviceAccountUpdateRequiredError}.
 */
export async function publishBeforeSignIn(options: {
  secret: string;
  audience: string;
  registry: string;
  /** The core's app id, or how to learn it; undefined: unknown, stay on Ed25519. */
  appId: string | (() => Promise<string | undefined>);
  fetch?: typeof fetch;
}): Promise<void> {
  const { subject } = identityOf(options.secret);
  const identity = identityKey(options.audience, subject);
  if (storedMark(options.registry, options.audience, subject)) {
    signsInComposite.set(identity, true);
    return;
  }
  // Not published on this server (as far as this device knows): Ed25519
  // until a publish here says otherwise.
  signsInComposite.set(identity, false);
  if (withoutPublish.has(options.registry)) return;
  const key = markKey(options.registry, options.audience, subject);
  let running = inFlight.get(key);
  if (!running) {
    running = publish(options, subject).finally(() => inFlight.delete(key));
    inFlight.set(key, running);
  }
  return running;
}

async function publish(
  options: {
    secret: string;
    audience: string;
    registry: string;
    appId: string | (() => Promise<string | undefined>);
    fetch?: typeof fetch;
  },
  subject: string,
): Promise<void> {
  const appId =
    typeof options.appId === "string"
      ? options.appId
      : await options.appId().catch(() => undefined);
  if (appId === undefined) return;
  const body = signKeyPublication(options.secret, { audience: appId });
  let status: number;
  const controller = typeof AbortController === "undefined" ? undefined : new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    const timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(() => {
        controller?.abort();
        reject(new Error("publish timed out"));
      }, PUBLISH_TIMEOUT_MS);
    });
    const request = (options.fetch ?? globalThis.fetch)(
      `${options.registry.replace(/\/$/, "")}/device-account-key`,
      {
        method: "POST",
        credentials: "omit",
        cache: "no-store",
        // A plain-text POST: a page on another origin sends it with no preflight.
        headers: { "content-type": "text/plain" },
        body: JSON.stringify(body),
        ...(controller ? { signal: controller.signal } : {}),
      },
    );
    const response = await Promise.race([request, timeout]);
    status = response.status;
    // A 200 counts only with the answer a backend that took the publish
    // gives (a proxy or an unrelated route can also say 200).
    if (status === 200) {
      const answer = (await Promise.race([response.json(), timeout]).catch(() => null)) as {
        published?: unknown;
        account?: unknown;
      } | null;
      // `account` is null until a sign-in founds the identity's account.
      if (
        answer?.published !== true ||
        (answer.account !== null && typeof answer.account !== "string")
      )
        status = 502;
    }
  } catch {
    // Offline, unreachable or slow: Ed25519 for now, published on a later sign-in.
    return;
  } finally {
    clearTimeout(timer);
  }
  if (status === 404) withoutPublish.add(options.registry);
  if (status === 200) {
    // Tokens for the client's scope and for the app's id reach the same core.
    markPublished(options.registry, options.audience, subject);
    markPublished(options.registry, appId, subject);
    retriedAfterRefusal.delete(subject);
  } else if (status === 426) throw new DeviceAccountUpdateRequiredError();
  // 404 (a backend or core from before published keys) and anything else:
  // stay on Ed25519, unmarked.
}
