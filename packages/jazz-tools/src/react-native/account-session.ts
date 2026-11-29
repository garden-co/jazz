import { getTrustedReservedSession } from "../runtime/db-internal-session.js";
import { resolveClientInternalSessionSync } from "../runtime/client-session.js";
import type { DbConfig } from "../runtime/db.js";
import { clientScope } from "../runtime/client-scope.js";
import type { Session } from "../runtime/context.js";
import { assertAccountConfig } from "../accounts/config-capability.js";
import type { NativeForegroundFactory } from "./native-foreground-db.js";

/** The same native account admission is used by contexts and device receipts. */
export function beginNativeAccountSession(
  factory: NativeForegroundFactory,
  config: DbConfig,
  session: Session,
  /** For a user signed in through the app's backend: the app's own bearer. */
  bearer?: string,
  encrypted = false,
): Uint8Array {
  assertAccountConfig(config);
  if (!config.accountId || !config.accountRegistryAuthority) {
    throw new Error("Native account admission requires an account handle");
  }
  if (
    !factory.beginAccountSession ||
    !factory.attachAccountSchema ||
    !factory.releaseAccountSession ||
    !factory.refreshAccountSession
  ) {
    throw new Error("React Native accounts require a matching native account-admission build");
  }
  // A local-first account presents its own token; a user signed in through
  // the app's backend presents the app's bearer, which the backend reads.
  const credential = config.cookieSession
    ? { bearer: requireBearer(bearer) }
    : { jwt: config.jwtToken };
  const deviceAccountSecret =
    encrypted &&
    !config.cookieSession &&
    session.issuer === "urn:jazz:local-first" &&
    session.authMode === "device-account" &&
    getTrustedReservedSession(config)?.user_id === session.user_id
      ? config.encryption?.accountSecret?.()
      : undefined;
  return factory.beginAccountSession(
    JSON.stringify({
      registry: config.accountRegistryAuthority,
      app_id: clientScope(config),
      env: config.env ?? "dev",
      account_id: config.accountId,
      issuer: session.issuer,
      subject: session.user_id,
      ...credential,
      // The app's real id, when it isn't its endpoint scope (`app_id`): the
      // account's encryption domain, as on the web and Node. For a device
      // account it is also the namespace it was founded under: native
      // admission checks the account against it and its socket states it
      // beside its token (`local_first_founding`). A user the backend signed
      // in states none on its socket; its backend vouches for its account.
      ...(config.localFirstFounding ? { founding: config.localFirstFounding } : {}),
      device_account_secret: deviceAccountSecret,
      claims: session.claims,
      server_url: config.serverUrl ?? null,
    }),
  );
}

/** Schema attachment consumes the one-shot setup on success or failure. */
export function attachNativeAccountSchema(
  factory: NativeForegroundFactory,
  pending: Uint8Array,
  schemaSource: string,
): Uint8Array {
  try {
    return factory.attachAccountSchema!(pending, schemaSource);
  } finally {
    factory.releaseAccountSession!(pending);
  }
}

export function resolveNativeSession(config: DbConfig) {
  const session = resolveClientInternalSessionSync({
    ...config,
    trustedReservedSession: getTrustedReservedSession(config),
  });
  if (!session) throw new Error("React Native account session could not be resolved");
  return session;
}

function requireBearer(bearer: string | undefined): string {
  if (bearer) return bearer;
  throw new Error(
    "A React Native user signed in through the app's backend syncs with the app's bearer: pass `bearer` to createJazzClient",
  );
}
