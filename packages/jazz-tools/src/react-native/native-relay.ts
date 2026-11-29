// A namespace import: a host or test stub without Platform is then native, not a link error.
import * as ReactNative from "react-native";
import { asVersionMismatch, REACT_NATIVE_WEB_UNSUPPORTED_ERROR } from "./errors.js";

/**
 * Load jazz-rn's relay, refusing the web target first. react-native-web has no
 * TurboModuleRegistry and no native build, so the relay cannot load there; the
 * lookup alone would fail with an unrelated TypeError.
 */
export async function importNativeRelay(): Promise<typeof import("jazz-rn/relay")> {
  if (ReactNative.Platform?.OS === "web") throw new Error(REACT_NATIVE_WEB_UNSUPPORTED_ERROR);
  const relay = await import("jazz-rn/relay");
  // A native build from another Jazz version fails installation with a
  // typed error that names both versions, before any account bytes cross.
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
