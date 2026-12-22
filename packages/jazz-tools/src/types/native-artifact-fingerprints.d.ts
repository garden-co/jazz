// Source-only checks do not build native artifacts. These declarations provide
// no runtime values; native producers supply the actual implementation modules.
declare module "*native-artifact-fingerprint-napi.js" {
  export const EXPECTED_NAPI_ARTIFACT_FINGERPRINT: string;
}
declare module "*native-artifact-fingerprint-wasm.js" {
  export const EXPECTED_WASM_ARTIFACT_FINGERPRINT: string;
  export const EXPECTED_WASM_PLAIN_ARTIFACT_FINGERPRINT: string;
}
