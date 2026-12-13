/** The `@vercel/sandbox` version the handover driver bundles. */
export declare const DRIVER_SANDBOX_SDK_VERSION: string;
/** The bundled handover driver: its source, and the file name it goes by in a Sandbox. */
export declare function bundleHandoverDriver(): Promise<{
  source: string;
  id: string;
  sdkVersion: string;
}>;
