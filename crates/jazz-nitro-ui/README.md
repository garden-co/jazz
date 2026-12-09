# jazz-nitro-ui

Jazz's native runtime for [NitroUI](https://nitro-ui.com/) apps: a NitroUI native module that installs Jazz's native relay into the app's JavaScript runtime, plus the platform services Jazz needs (storage directory, secure key storage, SHA-256).

Apps don't import it directly. They use `jazz-tools/nitro-ui`, which loads it:

```tsx
import { JazzProvider, useAll } from "jazz-tools/nitro-ui";
```

and list it in `app.json`, with its bundler plugin:

```json
{
  "modules": ["node_modules/jazz-nitro-ui"],
  "bundler": { "plugins": ["jazz-nitro-ui/bundler"] }
}
```

## How it works

- `JazzRelay` (C++, `cpp/`) is a Nitro hybrid object. Its `install(platform)` creates the same JSI foreground host that `jazz-rn` installs in React Native apps (`crates/jazz-rn/native/foreground-runtime.cpp`) over the relay's C ABI. It schedules JS work through Nitro's dispatcher instead of React Native's `CallInvoker`.
- `JazzPlatform` provides the storage root and secure storage: C++/Objective-C on iOS (Application Support, Keychain, CommonCrypto); Kotlin on Android (`noBackupFilesDir`, values sealed with an Android Keystore AES-GCM key, `MessageDigest`).
- `bundler.js` is a NitroUI bundler plugin. It replaces Jazz's browser runtime (`jazz-wasm`, OpenTelemetry) with a module that throws if loaded: NitroUI apps never load it, and OpenTelemetry's Node build can't be bundled. It also resolves React, NitroUI's packages and `jazz-nitro-ui` itself from the app, so only one copy of each is bundled and `jazz-tools` finds this module without declaring it. And it makes the app's entry import `jazz-tools/nitro-ui/globals` first, which installs the web globals Jazz uses that NitroUI's Hermes lacks (`structuredClone`, `AbortController`, `AbortSignal`) before any module that needs them loads.

## Building in this repository

The relay is built from Rust and staged into this package before `nitro-ui prepare`:

```bash
pnpm --filter jazz-rn build:relay:android   # and/or build:relay:ios on a Mac
pnpm --filter jazz-nitro-ui stage
```

`stage` copies the shared foreground host sources, the relay's C header, `JazzNativeRelay.xcframework` (iOS) and `android/jniLibs` (Android) here. NitroUI builds each module from its own folder, and SwiftPM requires binary targets inside the package. `nitro-ui prepare` generates the Nitro bindings into `nitrogen/generated`.

See `examples/todo-client-localfirst-nitro-ui` for an app.

The package is private for now; publishing it with prebuilt relays is a follow-up.
