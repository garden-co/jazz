// The plain WASM build has no end-to-end encryption. Asked to open an app
// that declares it, the page and the worker each refuse by name. Jazz never
// picks the plain build for such an app; this forces the choice.
import { describe, expect, it, vi } from "vitest";
import { app as encryptedApp } from "../../tests/fixtures/encrypted/jazz.generated.js";
import type { DbConfig } from "./db.js";
import { loadWasmModule } from "./wasm-loader.js";

vi.mock("./wasm-variant.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("./wasm-variant.js")>()),
  wasmVariantFor: () => "plain",
}));

describe("the plain WASM build and an app with end-to-end encryption", () => {
  it("lacks what an encrypted app opens with, in the page and in the worker", async () => {
    const plain = await loadWasmModule(undefined, "plain");
    expect(plain.EncryptionRuntime).toBeUndefined();
    // The worker refuses a keyless open without it (jazz-broker-worker-core.ts).
    expect((plain.WasmDb as { openBrowserKeyless?: unknown }).openBrowserKeyless).toBeUndefined();
    const full = await loadWasmModule(undefined, "full");
    expect(full.EncryptionRuntime).toBeDefined();
  });

  it("refuses to open the app in the page", async () => {
    const { DefaultRuntimeSource } = await import("./default-runtime-source.js");
    await expect(
      new DefaultRuntimeSource().load({
        appId: "plain-refusal",
        accountId: "alice",
        encryption: { app: encryptedApp },
      } as DbConfig),
    ).rejects.toThrow(
      "The WASM runtime does not support encrypted apps; rebuild the matching Jazz WASM artifact",
    );
  });
});
