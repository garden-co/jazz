import { Android, iOS, type HybridObject } from "nitro-core";

export * from "#nitro/JazzPlatform";

/**
 * The platform services Jazz's NitroUI client needs from the operating
 * system: where the relay keeps its SQLite store, and OS-protected storage for
 * the device's account selection.
 *
 * Applications never construct this directly; `jazz-tools/nitro-ui` does.
 */
@iOS({
  language: "c++",
  implementation: {
    className: "HybridJazzPlatform",
    include: "<JazzNitroUI/HybridJazzPlatform.hpp>",
  },
})
@Android({ language: "kotlin", implementation: { className: "HybridJazzPlatform" } })
export declare class JazzPlatform extends HybridObject {
  public constructor();

  /**
   * The directory the relay keeps its stores in: Application Support on iOS,
   * the app's no-backup files directory on Android. It is read only by native
   * code: `JazzRelay.install` takes this object, never a path string.
   */
  readonly storageRoot: string;

  /** Reads a value from the Keychain (iOS) or Keystore-encrypted storage (Android). */
  secureGet(key: string): string | undefined;

  /** Writes a value to the Keychain (iOS) or Keystore-encrypted storage (Android). */
  secureSet(key: string, value: string): void;

  /** Lowercase hex SHA-256 of the UTF-8 bytes of `value`. */
  sha256Hex(value: string): string;
}
