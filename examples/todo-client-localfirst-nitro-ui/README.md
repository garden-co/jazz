# todo-client-localfirst-nitro-ui

Local-first todos in a [NitroUI](https://nitro-ui.com/) app, with `jazz-tools/nitro-ui` and the `jazz-nitro-ui` native module.

NitroUI renders React to native views on Hermes, without React Native. Jazz runs here exactly as it does in the Expo and React Native examples: in Jazz's native relay, which `jazz-nitro-ui` installs into the app's JavaScript runtime. The app keeps its data on the device and, given a server URL, syncs it.

`<JazzProvider config={{ serverUrl }}>` owns the session. It starts (or reopens) a device account, keeps its key in the iOS Keychain or in an Android Keystore-sealed store, and opens the native client for it. `useAll`, `useOne` and `db` are the same as with `jazz-tools/expo`.

## What an app needs

- `jazz-tools` and `jazz-nitro-ui` as dependencies. `jazz-nitro-ui` is a NitroUI native module: `nitro-ui prepare` links it into the iOS and Android builds.
- In `app.json`, the module and the bundler plugin:
  ```json
  {
    "modules": ["node_modules/jazz-nitro-ui"],
    "bundler": { "plugins": ["jazz-nitro-ui/bundler"] }
  }
  ```
  The plugin leaves Jazz's browser runtime (WASM and its telemetry) out of the bundle. It also resolves React and NitroUI's packages from the app, so a monorepo can't bundle a second copy. It also resolves `jazz-nitro-ui` from the app, since `jazz-tools` loads it without declaring it.
- Import from `jazz-tools/nitro-ui`.

## Run it

Inside this repository, the app is installed on its own, not as part of Jazz's pnpm workspace: NitroUI's toolchain (React 19.3, its own bundler) would otherwise move dependencies the rest of the repository shares. It links `jazz-tools` and `jazz-nitro-ui` from the repository, and `jazz-nitro-ui` takes the relay from a local build:

```bash
pnpm install          # at the repository root
pnpm --filter jazz-tools build
cd examples/todo-client-localfirst-nitro-ui
pnpm install          # this app's own dependencies
# Build Jazz's native relay for the platform you run, and stage it into jazz-nitro-ui:
pnpm relay:android    # or pnpm relay:ios (on a Mac)
pnpm prepare:native   # nitro-ui prepare: generates the module's bindings, links native modules
pnpm android          # or pnpm ios
```

NitroUI's CLI needs [Bun](https://bun.sh), and its usual platform toolchains: Xcode 27 for iOS; JDK 17, the Android SDK and NDK for Android. See [NitroUI's installation guide](https://nitro-ui.com/docs/installation). Building Jazz from source also needs:

- Rust with the targets you build for: `rustup target add x86_64-linux-android aarch64-linux-android armv7-linux-androideabi` and `cargo install cargo-ndk` for Android (with `ANDROID_NDK_HOME` set, or an SDK with `ndk/` in it); the `*-apple-ios*` targets for iOS.
- For `pnpm --filter jazz-tools build`: the `wasm32-unknown-unknown` target and `wasm-pack`, since it also builds Jazz's WASM and Node runtimes.

`relay:android` builds all three Android ABIs. The example's `android/gradle.properties` gives Gradle a 4 GB heap; on a smaller machine, set `org.gradle.jvmargs=-Xmx2g` in `~/.gradle/gradle.properties`. The first Android build compiles Hermes from source and takes a while.

### Sync

To sync, start the app's backend (`pnpm backend`: `server.ts` serves Jazz under `/jazz` on port 1625 and keeps data in `.jazz/`). Then set `serverUrl` in `src/server-url.ts` to its URL as the device reaches it:

- iOS simulator: `http://localhost:1625/jazz`
- Android emulator: `http://10.0.2.2:1625/jazz`

With `serverUrl: null` the app keeps its todos on the device only.

## Notes

- Todos carry `owner_id`, and mutations are checked against `session.user`.
- NitroUI has no `Pressable`: buttons here are `Text` views with a `TapGestureRecognizer`.
- NitroUI has no app lifecycle events yet, so Jazz treats the app as always in the foreground: it doesn't pause or refresh sync when the app moves to the background and back.
