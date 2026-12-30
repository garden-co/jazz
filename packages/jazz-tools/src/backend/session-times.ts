import { parseJwtPayload } from "../runtime/client-session.js";
import type { Session } from "../runtime/context.js";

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
