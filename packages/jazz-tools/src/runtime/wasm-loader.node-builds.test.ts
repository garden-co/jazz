// Node loads either browser build from its package: the full one with the
// end-to-end encryption runtime, the plain one without, each checked against
// its own sealed fingerprint.
import { describe, expect, it } from "vitest";
import { EXPECTED_NATIVE_ARTIFACT_FINGERPRINTS } from "./native-artifact-fingerprints.js";
import { loadWasmModule } from "./wasm-loader.js";
import { plainWasmGlue } from "./wasm-glue-plain.js";

describe("Node loads either WASM build", () => {
  it("loads the full build with the encryption runtime", async () => {
    const full = await loadWasmModule(undefined);
    expect(full.nativeArtifactFingerprint()).toBe(EXPECTED_NATIVE_ARTIFACT_FINGERPRINTS.wasm);
    expect(typeof full.EncryptionRuntime).toBe("function");
    expect(typeof full.WasmDb.openMemoryEncrypted).toBe("function");
  });

  it("loads the plain build without it", async () => {
    const plain = await loadWasmModule(undefined, plainWasmGlue);
    expect(plain.nativeArtifactFingerprint()).toBe(EXPECTED_NATIVE_ARTIFACT_FINGERPRINTS.wasmPlain);
    expect(EXPECTED_NATIVE_ARTIFACT_FINGERPRINTS.wasmPlain).not.toBe(
      EXPECTED_NATIVE_ARTIFACT_FINGERPRINTS.wasm,
    );
    expect((plain as Record<string, unknown>).EncryptionRuntime).toBeUndefined();
    expect((plain.WasmDb as unknown as Record<string, unknown>).openMemoryEncrypted).toBe(
      undefined,
    );
    expect(typeof plain.WasmDb).toBe("function");
    expect(plain.generateId()).toMatch(/[0-9a-f-]{36}/);
  });
});
