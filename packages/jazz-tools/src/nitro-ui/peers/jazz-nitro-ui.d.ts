// What jazz-tools/nitro-ui uses of jazz-nitro-ui. tsconfig.json maps the
// package here: it is an optional peer that NitroUI apps install, and its
// sources are written for NitroUI's bundler, not for jazz-tools' NodeNext build.
import type { NativeForegroundRuntimeFactory } from "jazz-rn/foreground-host";

export * from "jazz-rn/foreground-host";
export interface JazzPlatform {
  readonly storageRoot: string;
  secureGet(key: string): string | undefined;
  secureSet(key: string, value: string): void;
  sha256Hex(value: string): string;
}
export function jazzPlatform(): JazzPlatform;
export function installNativeForegroundRuntime(): NativeForegroundRuntimeFactory;
