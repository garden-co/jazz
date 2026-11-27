import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { verifyPackageArtifacts } from "./verify-package-artifacts.mjs";

const fingerprintA = "a".repeat(64);
const fingerprintB = "b".repeat(64);

function writeFingerprint(path, symbol, fingerprint, plainFingerprint) {
  writeFileSync(
    path,
    `export const ${symbol} = ${JSON.stringify(fingerprint)};\n` +
      (plainFingerprint === undefined
        ? ""
        : `export const EXPECTED_WASM_PLAIN_ARTIFACT_FINGERPRINT = ${JSON.stringify(plainFingerprint)};\n`),
  );
}

function fixture({
  wasm = fingerprintA,
  napiManifest = fingerprintA,
  napiPointer = napiManifest,
  napiActual = napiPointer,
  compiledWasm = wasm,
  compiledNapi = napiManifest,
  // The plain build, without end-to-end encryption, is checked like the full one.
  wasmPlain = wasm,
  compiledWasmPlain = wasmPlain,
} = {}) {
  const root = mkdtempSync(join(tmpdir(), "jazz-package-artifacts-"));
  const wasmDir = join(root, "crates/jazz-wasm/pkg");
  const runtimeDir = join(root, "packages/jazz-tools/dist/runtime");
  const generationDir = join(root, "crates/jazz-napi/.native-artifacts/generation-test");
  mkdirSync(wasmDir, { recursive: true });
  mkdirSync(join(root, "crates/jazz-wasm/plain/pkg"), { recursive: true });
  writeFileSync(
    join(root, "crates/jazz-wasm/plain/pkg/.jazz-artifact-manifest.json"),
    JSON.stringify({
      kind: "wasm-plain",
      profile: "release",
      nativeArtifactFingerprint: wasmPlain,
    }),
  );
  mkdirSync(runtimeDir, { recursive: true });
  mkdirSync(generationDir, { recursive: true });
  writeFileSync(
    join(wasmDir, ".jazz-artifact-manifest.json"),
    JSON.stringify({ kind: "wasm", profile: "release", nativeArtifactFingerprint: wasm }),
  );
  writeFileSync(
    join(generationDir, ".jazz-artifact-manifest.json"),
    JSON.stringify({ kind: "napi", profile: "release", nativeArtifactFingerprint: napiManifest }),
  );
  writeFileSync(
    join(generationDir, "index.js"),
    `module.exports = { nativeArtifactFingerprint: () => ${JSON.stringify(napiActual)} };\n`,
  );
  writeFileSync(
    join(root, "crates/jazz-napi/native-binding.pointer.cjs"),
    `const nativeBinding = require("./.native-artifacts/generation-test/index.js");\nmodule.exports = { nativeBinding, expectedNativeArtifactFingerprint: ${JSON.stringify(napiPointer)} };\n`,
  );
  writeFingerprint(
    join(runtimeDir, "native-artifact-fingerprint-wasm.js"),
    "EXPECTED_WASM_ARTIFACT_FINGERPRINT",
    compiledWasm,
    compiledWasmPlain,
  );
  writeFingerprint(
    join(runtimeDir, "native-artifact-fingerprint-napi.js"),
    "EXPECTED_NAPI_ARTIFACT_FINGERPRINT",
    compiledNapi,
  );
  return { root };
}

test("package artifact hand-off checks self-contained staged receipts against injected WASM and active NAPI bindings", async () => {
  const { root } = fixture();
  await verifyPackageArtifacts(root, async () => fingerprintA);
});

test("package artifact hand-off rejects a stale Jazz Tools expectation", async () => {
  const { root } = fixture({ compiledWasm: fingerprintB });
  await assert.rejects(
    () => verifyPackageArtifacts(root, async () => fingerprintA),
    /WASM package hand-off mismatch/,
  );
});

test("package artifact hand-off rejects a packaged WASM runtime with a coherent stale receipt", async () => {
  const { root } = fixture({ wasm: fingerprintB, compiledWasm: fingerprintB });
  await assert.rejects(
    () => verifyPackageArtifacts(root, async () => fingerprintA),
    /manifest expects b{64}, module returns a{64}/,
  );
});

test("package artifact hand-off rejects an active NAPI binding that disagrees with its manifest and Jazz Tools", async () => {
  const { root } = fixture({
    napiManifest: fingerprintB,
    napiPointer: fingerprintB,
    napiActual: fingerprintA,
    compiledNapi: fingerprintB,
  });
  await assert.rejects(
    () => verifyPackageArtifacts(root, async () => fingerprintA),
    /manifest and jazz-tools expect b{64}, pointer expects b{64}, module returns a{64}/,
  );
});

test("package artifact hand-off rejects a NAPI pointer receipt that disagrees with its active manifest", async () => {
  const { root } = fixture({ napiPointer: fingerprintB });
  await assert.rejects(
    () => verifyPackageArtifacts(root, async () => fingerprintA),
    /manifest and jazz-tools expect a{64}, pointer expects b{64}, module returns b{64}/,
  );
});

test("package artifact hand-off checks the plain build against its own expectation and module", async () => {
  const plainModule = async (_root, kind) => (kind === "wasm-plain" ? fingerprintB : fingerprintA);
  const { root } = fixture({ wasmPlain: fingerprintB });
  await verifyPackageArtifacts(root, plainModule);
  await assert.rejects(
    () =>
      verifyPackageArtifacts(
        fixture({ wasmPlain: fingerprintB, compiledWasmPlain: fingerprintA }).root,
        plainModule,
      ),
    /plain WASM package hand-off mismatch: jazz-tools expects a{64}, native artifact is b{64}/,
  );
  await assert.rejects(
    () => verifyPackageArtifacts(root, async () => fingerprintA),
    /plain WASM package hand-off mismatch: manifest expects b{64}, module returns a{64}/,
  );
});
