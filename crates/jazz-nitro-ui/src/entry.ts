/**
 * The logic behind `jazz-nitro-ui`'s entry, given the classes of its two
 * hybrid objects. `index.ts` passes the real ones; tests pass stand-ins, so
 * this file imports nothing from Nitro.
 */
import {
  installForegroundRuntimeFactory,
  requireCompatibleRelay,
  type NativeForegroundRuntimeFactory,
  type NativeRelayProbe,
} from "jazz-rn/foreground-host";

export const UNAVAILABLE =
  "Jazz native relay is unavailable: add jazz-nitro-ui to the app's dependencies, run `nitro-ui prepare` and rebuild the native app.";

/** `JazzRelay` as this entry uses it: its ABI plus the raw JSI method its C++ class adds. */
export interface InstallableRelay<Platform> {
  readonly abiVersion: number;
  install?(platform: Platform): void;
}

export function createEntry<Platform>(
  Relay: new () => InstallableRelay<Platform>,
  Platform: new () => Platform,
) {
  let relay: InstallableRelay<Platform> | undefined;
  let platform: Platform | undefined;
  // Module state is per JS runtime, like the factory global: a reloaded
  // runtime starts over and installs again.
  let installed = false;

  function nativeRelay(): InstallableRelay<Platform> | undefined {
    if (relay !== undefined) return relay;
    try {
      relay = new Relay();
    } catch {
      // NitroModules throws when the class isn't registered: the app's native
      // build doesn't contain this module.
      return undefined;
    }
    return relay;
  }

  /** The platform services (storage root, secure storage, SHA-256). */
  function jazzPlatform(): Platform {
    if (platform !== undefined) return platform;
    try {
      platform = new Platform();
    } catch {
      throw new Error(UNAVAILABLE);
    }
    return platform;
  }

  /**
   * Install and retrieve the private JSI foreground-runtime factory. The ABI
   * is checked before anything is installed: a JavaScript bundle never
   * attaches to a native relay of another version.
   */
  function installNativeForegroundRuntime(): NativeForegroundRuntimeFactory {
    const native = nativeRelay();
    const probe: NativeRelayProbe | undefined = native && {
      getAbiVersion: () => native.abiVersion,
    };
    requireCompatibleRelay(probe, UNAVAILABLE);
    if (!installed) {
      if (typeof native!.install !== "function") throw new Error(UNAVAILABLE);
      native!.install(jazzPlatform());
      installed = true;
    }
    return installForegroundRuntimeFactory(probe, UNAVAILABLE);
  }

  return { jazzPlatform, installNativeForegroundRuntime };
}
