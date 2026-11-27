import { describe, expect, it } from "vitest";
import { app as encryptedApp } from "../../tests/fixtures/encrypted/jazz.generated.js";
import { app as plainApp } from "../../tests/typed-app/apps/thin/jazz.generated.js";
import { declaresEncryption } from "../encryption/plain-schema.js";
import { wasmVariantFor, type WasmVariantHost } from "./wasm-variant.js";

// A page whose bundler resolves the glue's own binary URL.
const bundledPage: WasmVariantHost = { node: false, locatesOwnWasm: false };

describe("wasmVariantFor", () => {
  it("reads the fixtures as one encrypted and one plain app", () => {
    expect(declaresEncryption(encryptedApp)).toBe(true);
    expect(declaresEncryption(plainApp)).toBe(false);
  });

  it("loads the full build for an app that declares encryption", () => {
    expect(wasmVariantFor({ encryption: { app: encryptedApp } }, bundledPage)).toBe("full");
  });

  it("loads the plain build for an app that declares none", () => {
    expect(wasmVariantFor({ encryption: { app: plainApp } }, bundledPage)).toBe("plain");
    expect(wasmVariantFor({}, bundledPage)).toBe("plain");
  });

  it("keeps the full build for an app that names its own binary", () => {
    for (const runtimeSources of [
      { wasmUrl: "/assets/jazz_wasm_bg.wasm" },
      { baseUrl: "/assets/" },
      { wasmSource: new Uint8Array([0, 97, 115, 109]) },
      { wasmModule: {} as WebAssembly.Module },
      // The worker an app serves is the full build's.
      { brokerWorkerUrl: "/assets/jazz-broker-worker.js", wasmVersion: "v1" },
    ])
      expect(wasmVariantFor({ encryption: { app: plainApp }, runtimeSources }, bundledPage)).toBe(
        "full",
      );
    // Asset options that name neither leave the choice to the schema.
    expect(
      wasmVariantFor(
        { encryption: { app: plainApp }, runtimeSources: { wasmVersion: "v1" } },
        bundledPage,
      ),
    ).toBe("plain");
  });

  it("keeps the full build in Node and where the runtime finds its binary itself", () => {
    const config = { encryption: { app: plainApp } };
    expect(wasmVariantFor(config, { node: true, locatesOwnWasm: false })).toBe("full");
    expect(wasmVariantFor(config, { node: false, locatesOwnWasm: true })).toBe("full");
  });

  it("reads this host as Node", () => {
    expect(wasmVariantFor({ encryption: { app: plainApp } })).toBe("full");
  });
});
