import nativeRelay from "./NativeJazzRelay";
import {
  installForegroundRuntimeFactory,
  requireCompatibleRelay,
  type NativeForegroundRuntimeFactory,
} from "./foreground-host.js";

/**
 * React Native's entry to the native foreground relay: the host-neutral
 * factory contract and codecs from `./foreground-host`, probed through the
 * `JazzRelay` TurboModule. This module re-exports exactly the fixed relay ABI;
 * the host seam (`installForegroundRuntimeFactory` and friends) stays in
 * `jazz-rn/foreground-host`.
 */
export {
  NATIVE_RELAY_ABI,
  NATIVE_RELAY_ABI_V1,
  decodeNativeForegroundResponse,
  encodeNativeForegroundCommand,
} from "./foreground-host.js";
export type {
  NativeForegroundCommand,
  NativeForegroundPermissionAdviceAction,
  NativeForegroundResponse,
  NativeForegroundRuntime,
  NativeForegroundRuntimeFactory,
  NativeForegroundSubscriptionEvent,
  NativeForegroundTransactionKind,
  NativeRelayAbiRange,
} from "./foreground-host.js";

const UNAVAILABLE =
  "Jazz native relay is unavailable: install a matching native development or release build containing the Jazz relay artifact. Expo Go never includes it.";

/**
 * Install and retrieve the private JSI foreground-runtime factory.
 *
 * @internal `jazz-tools/react-native` calls this once it selects the native
 * JSI engine instead of the browser/WASM runtime.
 */
export function installNativeForegroundRuntime(): NativeForegroundRuntimeFactory {
  return installForegroundRuntimeFactory(nativeRelay, UNAVAILABLE);
}

/**
 * Execute one opaque base64-encoded native-relay command after checking the
 * embedded ABI.
 *
 * The command codec is intentionally not defined by this package yet: it will
 * be generated from the shared relay command contract once the native module
 * is implemented. This adapter establishes the only permitted JS/native shape
 * in advance—one version probe plus encoded-binary commands—not a row-object
 * API.
 */
export async function executeNativeRelayCommand(commandBase64: string): Promise<string> {
  const relay = requireCompatibleRelay(nativeRelay, UNAVAILABLE);
  return relay.execute(commandBase64);
}
