import type { Db } from "jazz-tools";
import type { BackendClientSession, Jazz } from "jazz-tools/backend";

export type VerifiedRequest = {
  accountId: string;
  claims: Readonly<Record<string, unknown>>;
  /** Backend authority, with writes stamped as the signed-in caller. */
  db: Db;
};

/**
 * The caller behind an API request, from its Better Auth session cookie (see
 * `authenticate` in jazz.server.ts): their Jazz account, and a
 * backend-authority `Db` of `client` that stamps writes as them.
 *
 * Returns null when nobody is signed in, or the caller has no Jazz account
 * yet (they get one when the browser first signs in to Jazz). Anything else,
 * such as an unreachable sync server, is rethrown.
 */
export async function verifiedRequest(
  jazz: Jazz,
  client: BackendClientSession,
  request: Request,
): Promise<VerifiedRequest | null> {
  const session = await jazz.sessionFor(request).catch((error: unknown) => {
    // A NoJazzAccountError, by its code: this module stays free of the backend's runtime.
    if ((error as { code?: unknown } | null)?.code === "no_account") return null;
    throw error;
  });
  if (!session?.user) return null;
  return {
    accountId: session.user,
    claims: session.claims,
    db: await client.withAttribution(session),
  };
}
