import { asVersionMismatch } from "../react-native/errors.js";
import type { NativeForegroundModule } from "../react-native/native-foreground-db.js";

/**
 * Load NitroUI's native relay (`jazz-nitro-ui`): the same foreground host and
 * codecs React Native uses, installed through Nitro instead of a TurboModule.
 */
export async function importNativeRelay(): Promise<NativeForegroundModule> {
  const relay = await import("jazz-nitro-ui");
  // A native build from another Jazz version fails installation with a typed
  // error that names both versions, before any account bytes cross.
  return {
    ...relay,
    installNativeForegroundRuntime: () => {
      try {
        return relay.installNativeForegroundRuntime();
      } catch (error) {
        throw asVersionMismatch(error);
      }
    },
  };
}
