import { NativeRuntimeSource } from "../native-host/runtime-source.js";
import { importNativeRelay } from "./native-relay.js";

export type { ReactNativeDbConfig, ReactNativeRelayConfig } from "../native-host/runtime-source.js";

/** React Native's runtime source: the native foreground relay through `jazz-rn`. */
export class ReactNativeRuntimeSource extends NativeRuntimeSource {
  constructor() {
    super(importNativeRelay);
  }
}
