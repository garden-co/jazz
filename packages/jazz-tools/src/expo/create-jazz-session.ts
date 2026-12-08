import { createAccountManager, type AccountManagerConfig } from "./create-account-manager.js";
import type { JazzClient } from "../react-native/create-jazz-client.js";
import {
  openNativeSessionCoreWith,
  type NativeJazzClientConfig,
} from "../react-native/native-session-core.js";
import type { UserFollowingSession } from "../session/follow-user.js";
import {
  createStartedJazzSession,
  ownJazzSession,
  type JazzSession,
} from "../session/jazz-session.js";

export type JazzClientConfig = NativeJazzClientConfig<AccountManagerConfig>;

/** Every option `createJazzClient` takes on this host, checked against its config type. */
const NATIVE_SESSION_OPTIONS = {
  serverUrl: true,
  initial: true,
  linkDeviceAccountOnSignUp: true,
  onSignedOut: true,
  scope: true,
  driver: true,
  env: true,
  runtimeSources: true,
  dbName: true,
  initialSyncFlushEvery: true,
  logLevel: true,
  telemetryCollectorUrl: true,
  devMode: true,
  slowQueryThresholdMs: true,
  subscriptionBacklogRows: true,
  bearer: true,
  nativeRelay: true,
  profile: true,
  encryption: true,
} as const satisfies Record<Exclude<keyof JazzClientConfig, "appId" | "backendSecret">, true>;

/**
 * Open a Jazz session on this device: who is signed in, and the client that
 * reads and writes as them. Resolves once it started; rejects if it can't.
 * Your backend decides who is signed in; call `session.refresh()` after your
 * own sign-in or sign-out.
 */
export function createJazzClient(config: JazzClientConfig): Promise<JazzSession<JazzClient>> {
  return createStartedJazzSession(config, openNativeSessionCore);
}

/**
 * Open a Jazz session on this device and return it at once, while it starts
 * (`status: "starting"`), for apps that render without a framework provider:
 * show a loading screen from `getSnapshot()` and `subscribe()`, then the app
 * once it is `ready` (or `signed-out`). A startup that fails leaves the session
 * in `error` with the cause in `snapshot.error`; `retry()` starts it again.
 * Unlike `createJazzClient`, a failed start doesn't close the session: call
 * `close()` when the app is done with it. Pass it to `<JazzProvider session>`
 * to render it in a framework.
 */
export function startJazzClient(config: JazzClientConfig): JazzSession<JazzClient> {
  return ownJazzSession(config, openNativeSessionCore);
}

/** @internal The session core `createJazzClient`, `startJazzClient` and `<JazzProvider>` own. */
export function openNativeSessionCore(
  config: JazzClientConfig,
): Promise<UserFollowingSession<JazzClient>> {
  return openNativeSessionCoreWith(config, createAccountManager, NATIVE_SESSION_OPTIONS);
}
