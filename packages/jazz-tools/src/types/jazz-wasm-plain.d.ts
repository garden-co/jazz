// `jazz-wasm/plain`: jazz-wasm's browser build without end-to-end encryption
// (crates/jazz-wasm/plain/pkg), for apps that declare none. The browser
// build's API without the encryption runtime: `EncryptionRuntime` and the
// `WasmDb` encryption methods are absent at run time, though typed here.
declare module "jazz-wasm/plain" {
  export * from "jazz-wasm";
  export { default } from "jazz-wasm";
}
