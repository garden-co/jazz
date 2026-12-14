import {
  createNativeAccountManager,
  type AccountManagerConfig,
  type AccountManagerOptions,
} from "../native-host/create-account-manager.js";
import { importNativeRelay } from "./native-relay.js";

export type { AccountManagerConfig, AccountManagerOptions };

/** Prepare native crypto and retained selection without opening a Jazz context. */
export function createAccountManager(
  config: AccountManagerConfig,
  options: AccountManagerOptions = {},
) {
  return createNativeAccountManager(config, options, importNativeRelay);
}
