import { clientRegistryUrl } from "../accounts/account-manager-core.js";
import type { AccountStore } from "../accounts/persistence.js";
import {
  createNativeAccountManager,
  type AccountManagerOptions,
} from "../native-host/create-account-manager.js";
import type { AccountManagerConfig } from "../expo/create-account-manager.js";
import { importNativeRelay } from "./native-relay.js";

export type { AccountManagerConfig };

/**
 * Prepare retained accounts without opening a database or a Jazz context.
 * The device's account selection lives in the Keychain (iOS) or
 * Keystore-encrypted storage (Android), through `jazz-nitro-ui`.
 */
export async function createAccountManager(
  config: AccountManagerConfig,
  options: AccountManagerOptions = {},
) {
  const registry = clientRegistryUrl(config);
  const native = await import("jazz-nitro-ui");
  const factory = native.installNativeForegroundRuntime();
  if (typeof factory.withAccountStoreLock !== "function") {
    throw new Error("NitroUI accounts require a matching native build with atomic account storage");
  }
  const platform = native.jazzPlatform();
  const scope = JSON.stringify([
    "jazz-account-selection-v1",
    registry,
    config.env ?? "dev",
    config.profile ?? "default",
  ]);
  // The same key Expo derives, so the two hosts name a selection alike.
  const key = `jazz.account-selection-v1.${platform.sha256Hex(scope)}`;
  const store: AccountStore = {
    read: async () => platform.secureGet(key) ?? null,
    async update(transform) {
      factory.withAccountStoreLock!(() => {
        // Synchronous secure storage keeps the whole read/modify/write inside
        // the native lock, as on Expo.
        const replacement = transform(platform.secureGet(key) ?? null);
        platform.secureSet(key, replacement);
      });
    },
  };
  return createNativeAccountManager({ ...config, store }, options, importNativeRelay);
}
