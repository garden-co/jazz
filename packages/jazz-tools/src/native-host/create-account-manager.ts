import { installNativeRuntimeEntropy } from "../runtime/runtime-entropy.js";
import {
  clientRegistryUrl,
  deviceOnlyFetch,
  foundingOption,
} from "../accounts/account-manager-core.js";
import { clientScope } from "../runtime/client-scope.js";
import { prepareAccountManager, type AccountStore } from "../accounts/persistence.js";
import type { AppBearer } from "../accounts/enrollment.js";
import { formatAuthSecret, parseAuthSecret } from "../runtime/auth-secret-codec.js";
import type { ImportNativeRelay } from "./runtime-source.js";

export interface AccountManagerConfig {
  /**
   * Backend and test code only; a browser client leaves it out and is scoped
   * by `serverUrl` (see `clientScope`).
   */
  appId?: string;
  /** The app id an existing local-first app's users were created under. */
  scope?: string;
  /**
   * The app's Jazz endpoint, its backend's `createJazz` mount. `null` keeps
   * Jazz on this device only: no server, no sign-in, one local-first account.
   */
  serverUrl: string | null;
  /** Atomic OS-protected storage scoped to this application, registry, and profile. */
  store: AccountStore;
  /**
   * The app's own token for its backend (an app has no cookie to send), read
   * whenever it is needed: sent as `Authorization: Bearer` when signing in
   * through the backend (the session's `refresh()` and `linkDeviceAccount()`) and on the device's sync
   * connection, where the backend's `authenticate` reads who the user is.
   */
  bearer?: AppBearer;
}

/** @internal What the session knows of the app beyond the account config. */
export interface AccountManagerOptions {
  /**
   * The app encrypts end to end: on a device with no device account yet,
   * wait until the backend names the app id to found one under (its
   * encryption domain), rather than found it under the endpoint offline.
   */
  encrypts?: boolean;
}

/**
 * Prepare native crypto and retained selection without opening a Jazz context,
 * on any host that runs the native foreground relay.
 */
export async function createNativeAccountManager(
  config: AccountManagerConfig,
  options: AccountManagerOptions,
  importNativeRelay: ImportNativeRelay,
) {
  const registry = clientRegistryUrl(config);
  const native = await importNativeRelay();
  const crypto = native.installNativeForegroundRuntime();
  const generateSecret = crypto.accountSecret;
  const mintToken = crypto.mintLocalFirstToken;
  if (typeof generateSecret !== "function" || typeof mintToken !== "function") {
    throw new Error("Jazz accounts require a matching native build with account crypto support");
  }
  if (!config.store)
    throw new Error(
      "createJazzClient from jazz-tools/react-native needs a `store`: an atomic AccountStore ({ read, update }) backed by OS-protected storage. jazz-tools/expo supplies one from expo-secure-store.",
    );
  installNativeRuntimeEntropy(generateSecret);
  return prepareAccountManager({
    appId: clientScope(config),
    registry,
    store: config.store,
    bearer: config.bearer,
    ...(config.serverUrl === null ? { fetch: deviceOnlyFetch } : {}),
    generateSecret: () => formatAuthSecret(generateSecret()),
    mintToken: (secret, audience) =>
      mintToken(parseAuthSecret(secret), audience, 3600, Math.floor(Date.now() / 1000)),
    // An app scoped by its endpoint founds new device accounts under the app
    // id its backend names: the one the app's Node, browser and other native
    // clients encrypt under.
    ...foundingOption(config, registry, {
      encrypts: options.encrypts,
      // A native app signs in through its backend with its bearer only.
      beforeSignIn: !!config.bearer,
    }),
  });
}
