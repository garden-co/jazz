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

// Marks that an identity's composite key is published, in localStorage as
// `jazz-device-account-published:<normalized audience>|<subject>` = "1". Only a
// cache, safe to lose: without it the client publishes again (the same key
// is a no-op that answers the same account) and marks it again.
const MARK_PREFIX = "jazz-device-account-published:";
const published = new Set<string>();

/** Keyed by the audience's normalized form, so an endpoint and its app id match as tokens do. */
function markKey(audience: string, subject: string): string {
  return `${MARK_PREFIX}${normalizeAudience(audience)}|${subject}`;
}

function storage(): Storage | undefined {
  try {
    return typeof localStorage === "undefined" ? undefined : localStorage;
  } catch {
    return undefined;
  }
}

/** Whether `subject`'s key is known published for tokens of `audience`. */
export function isMarkedPublished(audience: string, subject: string): boolean {
  const key = markKey(audience, subject);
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

function markPublished(audience: string, subject: string): void {
  const key = markKey(audience, subject);
  published.add(key);
  try {
    storage()?.setItem(key, "1");
  } catch {
    // As above.
  }
}

/** @internal For tests: forget every mark this process holds. */
export function forgetPublishedMarks(): void {
  published.clear();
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
  if (isMarkedPublished(options.audience, subject) || withoutPublish.has(options.registry)) return;
  const key = markKey(options.audience, subject);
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
    status = (await Promise.race([request, timeout])).status;
  } catch {
    // Offline, unreachable or slow: Ed25519 for now, published on a later sign-in.
    return;
  } finally {
    clearTimeout(timer);
  }
  if (status === 404) withoutPublish.add(options.registry);
  if (status === 200) {
    // Tokens for the client's scope and for the app's id reach the same core.
    markPublished(options.audience, subject);
    markPublished(appId, subject);
  } else if (status === 426) throw new DeviceAccountUpdateRequiredError();
  // 404 (a backend or core from before published keys) and anything else:
  // stay on Ed25519, unmarked.
}
