// Stage Jazz's native relay into this NitroUI module.
//
// NitroUI builds a module from its own directory (SwiftPM requires a binary
// target inside the package root), so the shared foreground host sources, the
// relay's C header and the relay builds are copied here from crates/jazz-rn.
// Build the relay first: `pnpm --filter jazz-rn build:relay:ios` and/or
// `build:relay:android`. Platforms without a relay build are skipped, so an
// Android-only machine can stage Android alone.
import { cpSync, existsSync, mkdirSync, rmSync } from "node:fs";
import { join, resolve } from "node:path";

const module = resolve(import.meta.dirname, "..");
const root = resolve(module, "../..");
const rn = join(root, "crates/jazz-rn");

const native = join(module, "native");
rmSync(native, { recursive: true, force: true });
mkdirSync(join(native, "include"), { recursive: true });
for (const file of [
  "foreground-runtime.cpp",
  "foreground-runtime.h",
  "foreground-tick-diagnostic.h",
  "account-store-lock.h",
]) {
  cpSync(join(rn, "native", file), join(native, file));
}
cpSync(
  join(root, "crates/jazz-native-relay/include/jazz_native_relay.h"),
  join(native, "include/jazz_native_relay.h"),
);

const staged = ["shared foreground host"];
const ios = join(rn, "npm/ios/JazzNativeRelay.xcframework");
const iosTarget = join(module, "JazzNativeRelay.xcframework");
rmSync(iosTarget, { recursive: true, force: true });
if (existsSync(ios)) {
  cpSync(ios, iosTarget, { recursive: true });
  staged.push("iOS relay");
}
const android = join(rn, "npm/android/android/src/main/jniLibs");
const androidTarget = join(module, "android/jniLibs");
rmSync(androidTarget, { recursive: true, force: true });
if (existsSync(android)) {
  cpSync(android, androidTarget, { recursive: true });
  staged.push("Android relay");
}
console.log(`jazz-nitro-ui: staged ${staged.join(", ")}`);
if (staged.length === 1) {
  console.warn(
    "jazz-nitro-ui: no relay build found. Run `pnpm --filter jazz-rn build:relay:ios` or `build:relay:android` first.",
  );
}
