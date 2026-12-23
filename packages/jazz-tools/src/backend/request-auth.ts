import {
  LOCAL_FIRST_JWT_ISSUER,
  parseJwtPayload,
  internalSessionFromVerifiedReservedJwtPayload,
  type JwtPayload,
} from "../runtime/client-session.js";
import { authorTokenFor } from "../runtime/local-first-sign-in.js";
import type { Session } from "../runtime/context.js";
import { localFirstAccountId } from "../accounts/local-first.js";
import { verifyLocalFirstToken } from "../runtime/local-first-token.js";

/**
 * The request's credential was missing, malformed or unverifiable (as
 * `fromJWT` finds it): the caller should authenticate (HTTP 401). Every other
 * failure, such as an unreachable key set, is the server's problem and stays
 * a plain `Error`.
 *
 * `jazz-tools/backend` is often loaded outside an app's bundle, so a caller
 * can see this error from a different copy of the class: match it with
 * `isRequestAuthenticationError`, which also compares the name.
 */
export class RequestAuthenticationError extends Error {
  readonly name = "RequestAuthenticationError";

  constructor(
    message: string,
    options: {
      /** A machine-readable reason, when there is one. */
      code?: string;
      cause?: unknown;
    } = {},
  ) {
    super(message, options.cause === undefined ? undefined : { cause: options.cause });
    if (options.code !== undefined) this.code = options.code;
  }

  readonly code?: string;
}

/** Whether `error` is a `RequestAuthenticationError`, from any copy of jazz-tools. */
export function isRequestAuthenticationError(error: unknown): error is RequestAuthenticationError {
  return (
    error instanceof RequestAuthenticationError ||
    (error instanceof Error && error.name === "RequestAuthenticationError")
  );
}

/**
 * The request's credential could not be checked because what checks it is
 * unreachable (`fromJWT`'s JWKS is down, errors or times out): neither the
 * caller's fault nor proof the credential is bad. createJazz answers 503
 * with `Retry-After`, so the client retries and stays signed in.
 */
export class AuthenticationUnavailableError extends Error {
  readonly name = "AuthenticationUnavailableError";
}

/** Whether `error` is an `AuthenticationUnavailableError`, from any copy of jazz-tools. */
export function isAuthenticationUnavailableError(
  error: unknown,
): error is AuthenticationUnavailableError {
  return (
    error instanceof AuthenticationUnavailableError ||
    (error instanceof Error && error.name === "AuthenticationUnavailableError")
  );
}

// Only verified requests that completed account admission receive this capability.
// `audience` is what the proof was verified for, when it isn't `appId` (an
// endpoint URL an app-less browser names): the account's namespace too.
const localFirstProofs = new WeakMap<
  Session,
  Readonly<{ token: string; appId: string; audience?: string; publishedKey?: Uint8Array }>
>();
const sessionTimes = new WeakMap<Session, number>();
/** Note when `session` was established (Unix ms): a later `forUser` of it states this time. */
export function noteEstablished(session: Session, at: number): void {
  sessionTimes.set(session, at);
}
/** When `session` was established (Unix ms): now, unless `sessionFor` made it. */
export function establishedAt(session: Session): number {
  return sessionTimes.get(session) ?? Date.now();
}

/** When a device account's proof expires (Unix seconds), which its token says. */
export function proofExpiry({ token }: { token: string }): number {
  const exp = parseJwtPayload(token)?.exp;
  return typeof exp === "number" ? exp : 0;
}

export function verifiedLocalFirstRequestProof(session: Session) {
  return localFirstProofs.get(session);
}

function requireJwtPayload(token: string): JwtPayload {
  const payload = parseJwtPayload(token);
  if (!payload) {
    throw new RequestAuthenticationError("Invalid JWT payload");
  }
  return payload;
}

function localFirstSessionFromVerifiedProof(payload: JwtPayload, verifiedUserId: string): Session {
  const session = internalSessionFromVerifiedReservedJwtPayload(payload, "device-account");
  if (!session) {
    throw new RequestAuthenticationError("Invalid JWT payload");
  }
  if (session.user_id !== verifiedUserId) {
    throw new RequestAuthenticationError("Invalid device account proof");
  }
  return session;
}

/**
 * Build the session a local-first guest's bearer token names, for trusted in-process harnesses that cannot await registry
 * admission (the policy test app).
 *
 * The account is the registry's deterministic founding account for the
 * verified subject, and native admission re-verifies the token against that
 * exact account on every ingress, so this grants nothing a forged token could
 * use.
 *
 * @internal
 */
export function localFirstSessionFromToken(minted: string, appId: string): Session {
  // The harness minted this token itself. A composite one has no published
  // key to check here, and its runtime admits only Ed25519: use the Ed25519
  // twin minted beside it, which proves the same subject.
  const token = authorTokenFor(minted);
  const payload = requireJwtPayload(token);
  let subject: string;
  try {
    if (payload.iss !== LOCAL_FIRST_JWT_ISSUER) throw new Error("not local-first");
    subject = verifyLocalFirstToken(token, appId);
  } catch {
    throw new Error("Invalid device account proof");
  }
  const session = localFirstSessionFromVerifiedProof(payload, subject);
  session.account_id = localFirstAccountId(appId, session.user_id);
  localFirstProofs.set(session, { token, appId });
  return session;
}

/**
 * The device-account proof a plain HTTP request carries: a local-first
 * token as `Authorization: Bearer` (what `db.getDeviceAccountProof()`
 * mints), or null for any other credential or none. Not verified here.
 */
export function deviceProofOf(request: Request): string | null {
  const match = request.headers.get("authorization")?.match(/^Bearer\s+(\S+)$/i);
  const token = match?.[1];
  if (!token) return null;
  return parseJwtPayload(token)?.iss === LOCAL_FIRST_JWT_ISSUER ? token : null;
}

/**
 * The session of a device account whose `token` the caller verified for
 * `audience` (its signature, issuer and expiry proved `subject`), on the
 * account the core admitted it as. The backend's runtime admits it from the
 * same proof, which it verifies again on each use, so the session acts only
 * while the proof is unexpired.
 */
export function deviceAccountSession(
  proof: { token: string; subject: string; account: string; publishedKey?: Uint8Array },
  appId: string,
  audience: string,
): Session {
  const session = localFirstSessionFromVerifiedProof(requireJwtPayload(proof.token), proof.subject);
  session.account_id = proof.account;
  localFirstProofs.set(session, {
    token: proof.token,
    appId,
    ...(audience === appId ? {} : { audience }),
    ...(proof.publishedKey ? { publishedKey: proof.publishedKey } : {}),
  });
  return session;
}
