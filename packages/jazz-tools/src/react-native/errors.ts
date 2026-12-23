export const REACT_NATIVE_NATIVE_RELAY_REQUIRED_ERROR =
  "React Native persistent runtime requires the installed JazzRelay native artifact and its platform-provided opaque nativeRelay capability";
export const REACT_NATIVE_NATIVE_RELAY_MEMORY_ONLY_ERROR =
  "React Native nativeRelay is only valid with persistent storage; remove nativeRelay when driver.type='memory'";
export const REACT_NATIVE_MEMORY_RUNTIME_UNSUPPORTED_ERROR =
  "React Native requires the installed JazzRelay native runtime; driver.type='memory' is not supported";
export const REACT_NATIVE_UNSUPPORTED_ERROR =
  "React Native native foreground does not support this operation yet";
export const REACT_NATIVE_WEB_UNSUPPORTED_ERROR =
  "Jazz's React Native client (jazz-tools/react-native, jazz-tools/expo) runs only in iOS and Android builds, not on the web target. For web, use the browser client from jazz-tools/react, for example in a .web.tsx platform file.";

/**
 * The app's native build and its JavaScript bundle come from different Jazz
 * versions: the installed `jazz-rn` native relay speaks another ABI than this
 * `jazz-tools` needs (an OTA update over an older binary, a stale dev build).
 * Rebuild the native app with matching `jazz-tools` and `jazz-rn` versions.
 */
export class NativeRelayVersionMismatchError extends Error {
  readonly code = "native-relay-version-mismatch" as const;
  constructor(
    /** The ABI the installed native build speaks. */
    readonly nativeAbi: number | undefined,
    /** The ABIs this JavaScript bundle speaks. */
    readonly javascriptAbi: { readonly minimum: number; readonly maximum: number } | undefined,
    options?: { cause?: unknown },
  ) {
    super(
      `Jazz's native build doesn't match its JavaScript: the installed jazz-rn native relay speaks ABI ${nativeAbi ?? "?"}, and this jazz-tools needs ABI ${javascriptAbi ? `${javascriptAbi.minimum}..=${javascriptAbi.maximum}` : "?"}. Rebuild the native app with matching jazz-tools and jazz-rn versions.`,
      options,
    );
    this.name = "NativeRelayVersionMismatchError";
  }
}

/** @internal `error` as a {@link NativeRelayVersionMismatchError} when jazz-rn reports an ABI mismatch. */
export function asVersionMismatch(error: unknown): unknown {
  const found = error as {
    code?: unknown;
    nativeAbi?: unknown;
    javascriptAbi?: { minimum: number; maximum: number };
  } | null;
  if (found?.code !== "native-relay-abi-mismatch") return error;
  return new NativeRelayVersionMismatchError(
    typeof found.nativeAbi === "number" ? found.nativeAbi : undefined,
    found.javascriptAbi,
    { cause: error },
  );
}
