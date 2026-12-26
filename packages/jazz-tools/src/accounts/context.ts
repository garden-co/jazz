import { clientScope } from "../runtime/client-scope.js";
import { PlatformURL } from "../runtime/platform-url.js";
import { resolveServerUrl } from "../runtime/url.js";
import { admitAccountConfig } from "./config-capability.js";
import type { AccountHandle } from "./state.js";
import { resolveSchemaSource } from "../schema-source.js";
import {
  accountRegistry,
  accountToken,
  delegatedAccountClaims,
  deviceAccountSecretReader,
  localFirstFoundingOf,
  encryptionAppIdOf,
  AccountAuthError,
  onAccountInvalidated,
} from "./enrollment.js";
import { accountAppId } from "./local-first.js";
import {
  createDbWithRuntimeSource,
  holdCredentialRenewal,
  releaseUnusedLease,
  startBrowserWorkerLease,
  type Db,
  type DbConfig,
} from "../runtime/db.js";
import type { RuntimeSource } from "../runtime/runtime-source.js";
import {
  internalSessionFromVerifiedReservedJwtPayload,
  parseJwtPayload,
} from "../runtime/client-session.js";
import { setTrustedReservedSession } from "../runtime/db-internal-session.js";
import { AuthRenewalBackoff, authRetryDelay } from "../runtime/auth-renewal-backoff.js";
import { isRenewableAuthFailure } from "../runtime/auth-state.js";
import { renewsAfterRefusal } from "../runtime/local-first-sign-in.js";

/** Public clients always select an enrolled account, never an unverified principal. */
export type AccountDbConfig = Omit<
  DbConfig,
  | "secret"
  | "jwtToken"
  | "cookieSession"
  | "adminSecret"
  | "accountId"
  | "accountRegistryAuthority"
  | "localFirstFounding"
  | "localFirstWaitsMs"
> & {
  account: AccountHandle;
};

/** One canonical application endpoint for enrollment and context scope validation. */
export function accountRegistryUrl(serverUrl: string, appId: string): string {
  const url = new PlatformURL(resolveServerUrl(serverUrl));
  if (url.protocol === "ws:") url.protocol = "http:";
  if (url.protocol === "wss:") url.protocol = "https:";
  if (url.protocol !== "http:" && url.protocol !== "https:")
    throw new AccountAuthError("invalid_registry_url");
  if (url.username || url.password || url.search || url.hash)
    throw new AccountAuthError("invalid_registry_url");
  url.pathname = `${url.pathname.replace(/\/$/, "")}/apps/${accountAppId(appId)}/accounts`;
  return url.href;
}

function accountContextScope(config: AccountDbConfig): string {
  for (const key of [
    "secret",
    "jwtToken",
    "cookieSession",
    "adminSecret",
    "accountId",
    "accountRegistryAuthority",
    "localFirstFounding",
    "localFirstWaitsMs",
  ]) {
    if (Object.hasOwn(config, key)) throw new AccountAuthError("account_handle_required");
  }
  const { account } = config;
  const registry = accountRegistry(account);
  // Offline creation still has a configured registry authority; no request is made.
  if (
    !new PlatformURL(registry).pathname.endsWith(
      `/apps/${accountAppId(clientScope(config))}/accounts`,
    ) ||
    (config.serverUrl !== undefined &&
      accountRegistryUrl(config.serverUrl, clientScope(config)) !== registry)
  ) {
    throw new AccountAuthError("account_application_mismatch");
  }
  return registry;
}

/** @internal Resolve a handle for a host adapter; never accept copied credentials. */
export async function resolveAccountRuntimeConfig(config: AccountDbConfig): Promise<DbConfig> {
  const registry = accountContextScope(config);
  const { account, ...accountless } = config;
  // A device account's secret is its encryption recovery secret: the runtime
  // reads it from the handle when it needs it and keeps no copy.
  const runtimeConfig: Omit<AccountDbConfig, "account"> = accountless.encryption
    ? {
        ...accountless,
        encryption: {
          ...accountless.encryption,
          accountSecret: deviceAccountSecretReader(account),
        },
      }
    : accountless;
  const delegatedClaims = delegatedAccountClaims(account, registry);
  if (delegatedClaims) {
    // Signed in through the app's backend: no credential leaves this client.
    // The backend states the identity on every connection; this mirrored
    // session only shapes local permission checks.
    const delegated: DbConfig = {
      ...runtimeConfig,
      cookieSession: {
        account_id: account.id,
        issuer: account.identity.issuer,
        user_id: account.identity.subject,
        claims: { ...delegatedClaims },
        authMode: "external",
      },
      accountId: account.id,
      accountRegistryAuthority: registry,
      // Its encryption domain: the app id the backend named. It states no
      // founding (it sends no token of its own).
      ...(encryptionAppIdOf(account) !== undefined
        ? { localFirstFounding: encryptionAppIdOf(account) }
        : {}),
    };
    admitAccountConfig(delegated, account);
    return delegated;
  }
  const jwtToken = await accountToken(account, registry);
  const founding = localFirstFoundingOf(account);
  const resolved: DbConfig = {
    ...runtimeConfig,
    jwtToken,
    accountId: account.id,
    accountRegistryAuthority: registry,
    ...(founding !== undefined ? { localFirstFounding: founding } : {}),
  };
  if (account.identity.issuer === "urn:jazz:local-first") {
    setTrustedReservedSession(
      resolved,
      internalSessionFromVerifiedReservedJwtPayload(
        parseJwtPayload(jwtToken) ?? {},
        "device-account",
      ),
    );
  }
  admitAccountConfig(resolved, account);
  return resolved;
}

/** @internal Environment factories provide their native runtime source. */
export async function createAccountDbWithRuntimeSource(
  config: AccountDbConfig,
  runtimeSource: RuntimeSource<DbConfig>,
): Promise<Db> {
  accountContextScope(config);
  const { account } = config;
  let invalidated = false;
  let db: Db | undefined;
  const unsubscribe = onAccountInvalidated(account, () => {
    invalidated = true;
    if (db) {
      const closing = db;
      closing.abortGracefulShutdown();
      void closing
        .shutdown()
        .catch(() => closing.shutdown())
        .catch((error) => console.error("Account context shutdown failed", error));
    }
  });
  let lease: ReturnType<typeof startBrowserWorkerLease>;
  try {
    // The browser root is named by the account alone: boot its worker while
    // the account's credential resolves.
    const { account: _account, ...scope } = config;
    lease = startBrowserWorkerLease(
      {
        ...scope,
        accountId: account.id,
        accountRegistryAuthority: accountRegistry(account),
      },
      runtimeSource,
    );
    const resolved = await resolveAccountRuntimeConfig(config);
    const jwtToken = resolved.jwtToken;
    // From here the runtime adopts the lease or returns it itself.
    const opening = lease;
    lease = undefined;
    db = await createDbWithRuntimeSource(resolved, runtimeSource, opening);
    // Its proof for the backend's routes, for the app id it was founded under.
    if (resolved.localFirstFounding && account.identity.issuer === "urn:jazz:local-first")
      await db
        .renewFoundingProof(account)
        .catch((error) =>
          console.warn("jazz: couldn't mint the device account's proof for its backend", error),
        );
    // An encrypted app starts verifying its account at open, not at its first query.
    if (resolved.encryption) db.openClientFor(resolveSchemaSource(resolved.encryption.app));
    if (invalidated) {
      await db.shutdown();
      throw new AccountAuthError("account_logged_out");
    }
    const opened = db;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let refreshing = false;
    /** A refusal came while a refresh ran: renew once it ends. */
    let renewAfterRefresh = false;
    let stopped = false;
    let failedRefreshes = 0;
    /** The token this account last signed in with. */
    let currentToken = jwtToken;
    const renewals = new AuthRenewalBackoff();
    const scheduleIn = (delay: number, beforeRefresh?: () => void) => {
      if (timer) clearTimeout(timer);
      timer = setTimeout(() => {
        beforeRefresh?.();
        void refresh();
      }, delay);
      (timer as unknown as { unref?: () => void }).unref?.();
    };
    const schedule = (token: string) => {
      const expires = parseJwtPayload(token)?.exp;
      if (typeof expires !== "number" || !Number.isFinite(expires)) return;
      // Already expired, as when the app slept past its renewal timer (mobile
      // platforms suspend timers in the background): renew now rather than
      // leave nothing to renew it (#4248).
      if (expires * 1000 <= Date.now()) {
        renew();
        return;
      }
      // A token that lives to its scheduled refresh ends any renewal streak.
      scheduleIn(Math.max(1000, Math.min(2_147_483_647, (expires * 1000 - Date.now()) * 0.8)), () =>
        renewals.reset(),
      );
    };
    // Always through the timer, never inline: `schedule()` runs inside a
    // refresh, which an inline refresh would find still running and skip.
    // A refusal of the token a running refresh just handed over (it still
    // renews the founding proof) waits for that refresh, whose own
    // scheduling would otherwise replace it.
    const renew = () => {
      if (refreshing) renewAfterRefresh = true;
      else scheduleIn(renewals.next());
    };
    const refresh = async () => {
      if (refreshing || stopped) return;
      refreshing = true;
      try {
        // Its own runtime's credential, even after an upgrade forwards the Db.
        const token = await opened.refreshOwnAccountAuth(account);
        currentToken = token;
        failedRefreshes = 0;
        if (!stopped) schedule(token);
      } catch (error) {
        if (stopped) return;
        // A failed refresh must not end the refresh cycle: the current token
        // still expires, and nothing else would renew it before then.
        console.error("Account auth refresh failed", error);
        scheduleIn(authRetryDelay(failedRefreshes++));
      } finally {
        refreshing = false;
        if (renewAfterRefresh && !stopped) {
          renewAfterRefresh = false;
          renew();
        }
      }
    };
    // The refresh cycle below renews every refusal a new token can fix. A
    // user the backend signed in is held too, as a browser's cookie renews:
    // createJazzClient's backend watch reconnects or signs them in again.
    // An account opened without a session has nothing that does, and Global
    // waits outlast the refusal until the app reconnects.
    const releaseRenewal = holdCredentialRenewal(opened);
    const stopAuth = opened.onOwnAuthChanged((state) => {
      // A refused credential renews whatever the server called it: a
      // rotated signing key reads as "invalid" until a new token is issued.
      // A new token cannot fix an auth mode the app has turned off or a
      // revoked account identity. A user the backend signed in has no token
      // to renew: a new cookie is the backend's to set, and under
      // createJazzClient its backend watch asks the backend again.
      if (!jwtToken || !state.error) return;
      // A device account's refused post-quantum sign-in can also heal: a
      // composite token refused as invalid drops its stale published mark
      // and publishes again; an Ed25519 one refused for want of the
      // composite key (a publish that failed) publishes once more.
      const recovers = renewsAfterRefusal(currentToken, state.error);
      if (isRenewableAuthFailure(state.error) || recovers) renew();
    });
    opened.onShutdown(() => {
      stopped = true;
      if (timer) clearTimeout(timer);
      stopAuth();
      releaseRenewal();
      unsubscribe();
    });
    if (jwtToken) schedule(jwtToken);
    return opened;
  } catch (error) {
    // Return a lease the runtime never received before tearing it down.
    await releaseUnusedLease(lease);
    unsubscribe();
    try {
      if (db) await db.shutdown();
      else await runtimeSource.shutdown();
    } catch (cleanupError) {
      throw new AggregateError([error, cleanupError], "Account context startup failed");
    }
    throw error;
  }
}
