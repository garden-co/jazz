/**
 * How a client of a `createJazz` instance (`createJazzClient({ jazz })`)
 * reaches that Jazz's core, and the sessions `jazz.sessionFor` hands it.
 * `createJazz` provides the host; `createJazzClient` asks for it. A module of
 * its own, so neither of the two imports the other for it.
 */
import type { Session } from "../runtime/context.js";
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
  userSession(user: { userId: string; claims?: Record<string, unknown> }): Promise<Session>;
  /** Run `work`, which must reach the core at once (a client opening). */
  opening<T>(work: () => Promise<T>): Promise<T>;
  /** Count `client`'s app work in what the Jazz needs of its core; returns the unlink. */
  link(client: JazzClient): () => void;
}

const hosts = new WeakMap<object, () => Promise<JazzClientHost>>();

/** @internal `createJazz`: the host of each Jazz it returns, once its store is open. */
export function provideClientHost(jazz: object, host: () => Promise<JazzClientHost>): void {
  hosts.set(jazz, host);
}

/** The host of `jazz`, once its store is open; throws for anything `createJazz` didn't return. */
export function clientHostOf(jazz: unknown): Promise<JazzClientHost> {
  const host = typeof jazz === "object" && jazz !== null ? hosts.get(jazz) : undefined;
  if (!host) {
    throw new Error("createJazzClient: jazz must be the Jazz that createJazz returned");
  }
  return host();
}

/**
 * Who sent a request, as `jazz.sessionFor(request)` decides it: hand it to a
 * client of that Jazz (`client.forUser(session)`, `client.withAttribution(session)`).
 */
export interface JazzRequestSession {
  /** The id your `authenticate` names the user by, or the device account's own id. */
  readonly userId: string;
  /** Their Jazz account. */
  readonly account: string;
  /** What your permissions read as `session.claims`. */
  readonly claims: Readonly<Record<string, unknown>>;
  /** A device account (a guest), not a user your `authenticate` names. */
  readonly deviceAccount: boolean;
}

const sessions = new WeakMap<JazzRequestSession, Session>();

/** @internal The public face of a session `createJazz` decided. */
export function requestSessionOf(session: Session): JazzRequestSession {
  const shown: JazzRequestSession = Object.freeze({
    userId: session.user_id,
    account: session.account_id ?? "",
    claims: Object.freeze({ ...session.claims }),
    deviceAccount: session.authMode === "device-account",
  });
  sessions.set(shown, session);
  return shown;
}

/** @internal The session behind one `jazz.sessionFor` returned; throws for anything else. */
export function sessionOfRequest(session: unknown, caller: string): Session {
  const found =
    typeof session === "object" && session !== null
      ? sessions.get(session as JazzRequestSession)
      : undefined;
  if (!found) {
    throw new Error(
      `${caller}: pass a session jazz.sessionFor(request) returned, or the user's id as your authenticate names it`,
    );
  }
  return found;
}
