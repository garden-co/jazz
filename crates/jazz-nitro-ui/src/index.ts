/**
 * NitroUI's entry to Jazz's native foreground relay.
 *
 * The same contract React Native gets from `jazz-rn/relay`: the host-neutral
 * factory contract and codecs from `jazz-rn/foreground-host`, with the native
 * relay reached through Nitro HybridObjects instead of a TurboModule.
 * Applications use `jazz-tools/nitro-ui`, not this package directly.
 */
import { createEntry, type InstallableRelay } from "./entry";
import { JazzPlatform } from "./JazzPlatform.nitro";
import { JazzRelay } from "./JazzRelay.nitro";

export * from "jazz-rn/foreground-host";
export type { JazzPlatform };

const entry = createEntry(
  JazzRelay as unknown as new () => InstallableRelay<JazzPlatform>,
  JazzPlatform,
);

/** The platform services (storage root, secure storage, SHA-256). */
export const jazzPlatform = entry.jazzPlatform;

/**
 * Install and retrieve the private JSI foreground-runtime factory.
 *
 * @internal `jazz-tools/nitro-ui` calls this.
 */
export const installNativeForegroundRuntime = entry.installNativeForegroundRuntime;
