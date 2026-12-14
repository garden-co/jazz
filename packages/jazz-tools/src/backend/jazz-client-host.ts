/** Internal connection to a Jazz core and verified request sessions. */
import { withCanonicalUser } from "../runtime/author-id.js";
import type { PublicSession, Session } from "../runtime/context.js";
import type { JazzUser } from "./create-jazz.js";
import type { JazzClient } from "./create-jazz-session.js";

/** What a client of a `createJazz` instance opens with. */
export interface JazzClientHost {
  readonly appId: string;
  /** The environment the Jazz opens the app in. */
  readonly environment: string;
  /** The process-local URL of the Jazz's core. */
  readonly serverUrl: string;
  /** The secret the core admits the Jazz's own clients with. */
  readonly backendSecret: string;
  /** The bundle the Jazz published now (its app and permissions). */
  bundle(): string | undefined;
  /** `userId`'s session, on the account they already have (throws `NoJazzAccountError`). */
  userSession(user: JazzUser, caller: string): Promise<Session>;
  /** Resolve a verified grant to an existing account, with impersonation attribution. */
  accountSession(accountId: string, caller: string): Promise<Session>;
  /** Run `work`, which must reach the core at once (a client opening). */
  opening<T>(work: () => Promise<T>): Promise<T>;
  /** Count `client`'s app work in what the Jazz needs of its core; returns the unlink. */
  link(client: JazzClient): () => void;
}

const sessions = new WeakMap<PublicSession, { appId: string; session: Session }>();

/** @internal The public face of a session `createJazz` decided. */
export function requestSessionOf(appId: string, session: Session): PublicSession {
  const shown = withCanonicalUser(session);
  sessions.set(shown, { appId, session });
  return shown;
}

/** @internal The session behind one `jazz.sessionFor` returned; throws for anything else. */
export function sessionOfRequest(
  session: unknown,
  caller: string,
  appId: string | undefined,
): Session {
  const found =
    typeof session === "object" && session !== null
      ? sessions.get(session as PublicSession)
      : undefined;
  if (!found) {
    throw new Error(
      `${caller}: pass a session jazz.sessionFor(request) returned, { userId, claims? }, or { accountId }`,
    );
  }
  if (found.appId !== appId)
    throw new Error(`${caller}: the request session belongs to a different Jazz app`);
  return found.session;
}
