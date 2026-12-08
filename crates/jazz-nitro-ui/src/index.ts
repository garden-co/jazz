/**
 * NitroUI's entry to Jazz's native foreground relay.
 *
 * The same contract React Native gets from `jazz-rn/relay`: the host-neutral
 * factory contract and codecs from `jazz-rn/foreground-host`, with the native
 * relay reached through Nitro HybridObjects instead of a TurboModule.
 * Applications use `jazz-tools/nitro-ui`, not this package directly.
 */
import {
  installForegroundRuntimeFactory,
  requireCompatibleRelay,
  type NativeForegroundRuntimeFactory,
  type NativeRelayProbe,
} from "jazz-rn/foreground-host";
import { JazzPlatform } from "./JazzPlatform.nitro";
import { JazzRelay } from "./JazzRelay.nitro";

export * from "jazz-rn/foreground-host";
export type { JazzPlatform };

const UNAVAILABLE =
  "Jazz native relay is unavailable: add jazz-nitro-ui to the app's dependencies, run `nitro-ui prepare` and rebuild the native app.";

/** The typed `JazzRelay` plus the raw JSI method its C++ class adds. */
type InstallableRelay = JazzRelay & { install(platform: JazzPlatform): void };

let relay: InstallableRelay | undefined;
let platform: JazzPlatform | undefined;
// Module state is per JS runtime, like the factory global: a reloaded runtime
// starts over and installs again.
let installed = false;

function nativeRelay(): InstallableRelay | undefined {
  if (relay !== undefined) return relay;
  try {
    relay = new JazzRelay() as InstallableRelay;
  } catch {
    // NitroModules throws when the class isn't registered: the app's native
    // build doesn't contain this module.
    return undefined;
  }
  return relay;
}

/** The platform services (storage root, secure storage, SHA-256). */
export function jazzPlatform(): JazzPlatform {
  if (platform !== undefined) return platform;
  try {
    platform = new JazzPlatform();
  } catch {
    throw new Error(UNAVAILABLE);
  }
  return platform;
}

/**
 * Install and retrieve the private JSI foreground-runtime factory.
 *
 * The ABI is checked before anything is installed: a JavaScript bundle never
 * attaches to a native relay of another version.
 *
 * @internal `jazz-tools/nitro-ui` calls this.
 */
export function installNativeForegroundRuntime(): NativeForegroundRuntimeFactory {
  const native = nativeRelay();
  const probe: NativeRelayProbe | undefined = native && { getAbiVersion: () => native.abiVersion };
  requireCompatibleRelay(probe, UNAVAILABLE);
  if (!installed) {
    if (typeof native!.install !== "function") throw new Error(UNAVAILABLE);
    native!.install(jazzPlatform());
    installed = true;
  }
  return installForegroundRuntimeFactory(probe, UNAVAILABLE);
}
