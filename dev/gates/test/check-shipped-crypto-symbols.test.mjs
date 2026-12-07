import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { isProhibitedSymbol, snapshotArtifactPaths } from "../check-shipped-crypto-symbols.mjs";
import { planFor } from "../local-ci-equivalent.mjs";

const root = path.resolve(import.meta.dirname, "../../..");
const script = path.join(root, "dev/gates/check-shipped-crypto-symbols.mjs");
const label = "shipped crypto symbols";

const encoder = new TextEncoder();
const u32 = (value) => {
  const out = [];
  do {
    let byte = value & 0x7f;
    value >>>= 7;
    if (value) byte |= 0x80;
    out.push(byte);
  } while (value);
  return out;
};
const string = (text) => {
  const bytes = [...encoder.encode(text)];
  return [...u32(bytes.length), ...bytes];
};
const section = (id, payload) => [id, ...u32(payload.length), ...payload];

// Functions `() -> ()` with empty bodies and a name section naming them.
function moduleWithNames(names) {
  const functionNames = [
    ...u32(names.length),
    ...names.flatMap((name, i) => [...u32(i), ...string(name)]),
  ];
  return Uint8Array.from([
    ...[0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00],
    ...section(1, [1, 0x60, 0, 0]),
    ...section(3, [names.length, ...names.map(() => 0)]),
    ...section(10, [names.length, ...names.flatMap(() => [2, 0, 0x0b])]),
    ...section(0, [...string("name"), ...section(1, functionNames)]),
  ]);
}

// ML-DSA and the SHAKE / Keccak code it links, as a release build of the
// Node binding defines them (nm -C), with the SLH-DSA SHA-2 set jazz-e2ee
// uses and TLS's handshake code.
const ML_DSA_BUILD_SYMBOLS = [
  "<ml_dsa::crypto::ShakeState<shake::Shake<136>>>::absorb",
  "<ml_dsa::crypto::ShakeState<shake::Shake<168>>>::squeeze",
  "<shake::ShakeReader<168> as digest::XofReader>::read",
  "core::ptr::drop_glue::<ml_dsa::crypto::ShakeState<shake::Shake<136>>>",
  "core::ptr::drop_glue::<shake::ShakeReader<136>>",
  "keccak::backends::soft::keccak_p::<u64, 24>",
  "<&module_lattice::algebra::NttPolynomial<ml_dsa::algebra::BaseField> as core::ops::arith::Mul>::mul",
  "_RINvNtCs8uuN1nrGffB_4core3ptr9drop_glueINtCs7W79pXowJUy_5shake11ShakeReaderKj88_EECs2pA7T4Mbt1u_6ml_dsa",
  "<slh_dsa::hashes::sha2::Sha2L1<typenum::uint::UTerm> as slh_dsa::hashes::HashSuite>::prf_msg",
  "<jazz_e2ee::primitives::slh_dsa::CommitmentKey>::from_seed",
  "<&rustls::enums::HandshakeType as core::fmt::Debug>::fmt",
  "sha2::sha256::compress256",
  "SHA384_Update",
  "ssl3_do_handshake",
];

test("ML-DSA and the SHAKE and Keccak code it links pass, as do SHA-2, SLH-DSA SHA-2 sets and TLS", () => {
  for (const symbol of ML_DSA_BUILD_SYMBOLS) assert.ok(!isProhibitedSymbol(symbol), symbol);
});

test("post-quantum key exchange and SLH-DSA's SHAKE parameter sets are prohibited", () => {
  for (const symbol of [
    // SLH-DSA SHAKE sets: the slh-dsa crate's and fips205's names.
    "slh_dsa::hashes::shake::Shake128f",
    "<slh_dsa::signing_key::SigningKey<slh_dsa::hashes::shake::Shake256s>>::sign",
    "Shake128s",
    "Shake256f",
    "fips205::slh_dsa_shake_128s::try_keygen",
    "_ZN7fips20517slh_dsa_shake_192f6verify17h0123456789abcdefE",
    // Post-quantum E2EE.
    "ml_kem::kem::encapsulate",
    "ml-kem-768",
    "<kyber::Kyber768>::decapsulate",
    "ossl_PrivateKeyInfo_der_to_ml_kem_1024_decoder_functions",
    "x_wing::encapsulate",
    "XWing::decapsulate",
  ])
    assert.ok(isProhibitedSymbol(symbol), symbol);
});

test("the check fails on a prohibited WASM function name or native symbol", (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "symbols-"));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  const clean = path.join(dir, "clean.wasm");
  const planted = path.join(dir, "planted.wasm");
  fs.writeFileSync(clean, moduleWithNames(["jazz_wasm::run", ...ML_DSA_BUILD_SYMBOLS]));
  fs.writeFileSync(planted, moduleWithNames(["jazz_wasm::run", "ml_kem::kem::encapsulate"]));
  // Node's own OpenSSL (3.5) defines ML-KEM symbols: a native library that links them.
  const run = (wasm) => spawnSync(process.execPath, [script, wasm, process.execPath]);

  const wasm = run(planted);
  assert.equal(wasm.status, 1);
  assert.match(String(wasm.stderr), /Prohibited symbol: ml_kem::kem::encapsulate/);

  const native = run(clean);
  assert.equal(native.status, 1);
  assert.doesNotMatch(String(native.stderr), /jazz_wasm|sha2::/);
  assert.match(String(native.stderr), /Prohibited symbol: .*ml_kem/i);
});

test("the check of a WASM module alone fails on a prohibited function name", (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "symbols-"));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  const clean = path.join(dir, "clean.wasm");
  const planted = path.join(dir, "planted.wasm");
  fs.writeFileSync(clean, moduleWithNames(["jazz_wasm::run", ...ML_DSA_BUILD_SYMBOLS]));
  fs.writeFileSync(planted, moduleWithNames(["jazz_wasm::run", "ml_kem::kem::encapsulate"]));
  const run = (wasm) => spawnSync(process.execPath, [script, wasm]);

  assert.equal(run(clean).status, 0);
  const wasm = run(planted);
  assert.equal(wasm.status, 1);
  assert.match(String(wasm.stderr), /Prohibited symbol: ml_kem::kem::encapsulate/);
});

test("the package build checks the published WASM module after building it", () => {
  const workflow = fs.readFileSync(
    path.join(root, ".github/workflows/build-jazz-packages.yml"),
    "utf8",
  );
  const job = workflow.slice(workflow.indexOf("\n  build-wasm:\n"));
  const end = job.indexOf("\n  build-", 1);
  const steps = end === -1 ? job : job.slice(0, end);
  const build = steps.indexOf("run: pnpm --filter jazz-wasm build:full\n");
  const check = steps.indexOf(
    "run: node dev/gates/check-shipped-crypto-symbols.mjs crates/jazz-wasm/pkg/jazz_wasm_bg.wasm\n",
  );
  const upload = steps.indexOf("name: jazz-wasm-pkg");
  assert.ok(build >= 0, "the build-wasm job builds the release package");
  assert.ok(check > build, "the build-wasm job checks the module after building it");
  assert.ok(upload > check, "before uploading it");
});

test("the package build checks the published backend module before wasm-opt strips its names", () => {
  const workflow = fs.readFileSync(
    path.join(root, ".github/workflows/build-jazz-packages.yml"),
    "utf8",
  );
  const job = workflow.slice(workflow.indexOf("\n  build-wasm-backend:\n"));
  const steps = job.slice(0, job.indexOf("\n  test-wasm-durable-object:\n"));
  const build = steps.indexOf("run: pnpm --filter jazz-wasm build:backend\n");
  const check = steps.indexOf(
    "run: node dev/gates/check-shipped-crypto-symbols.mjs crates/jazz-wasm/backend/unstripped/jazz_wasm_backend_bg.wasm\n",
  );
  const upload = steps.indexOf("name: jazz-wasm-backend-pkg");
  assert.ok(build >= 0, "the build-wasm-backend job builds the backend module");
  assert.ok(check > build, "the build-wasm-backend job checks the module after building it");
  assert.ok(upload > check, "before uploading it");
});

test("CI checks the symbols of the artifacts the TypeScript examples partition produced", () => {
  const partition = planFor({ partition: "typescript-examples" });
  const check = partition.find((item) => item.label === label);
  assert.ok(check, "the partition must run the symbol check");
  assert.equal(check.executable, "node");
  assert.deepEqual(check.args, [
    "dev/gates/check-shipped-crypto-symbols.mjs",
    "--correctness-artifacts",
  ]);
  const producer = partition.findIndex(
    (item) => item.label === "native correctness-artifact producer",
  );
  assert.ok(producer >= 0 && producer < partition.indexOf(check), "after the producer");
});

test("the check reads several files, WASM modules and native libraries alike", (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "symbols-"));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  const clean = path.join(dir, "clean.wasm");
  const planted = path.join(dir, "planted.wasm");
  fs.writeFileSync(clean, moduleWithNames(["jazz_wasm::run"]));
  fs.writeFileSync(planted, moduleWithNames(["ml_kem::kem::encapsulate"]));
  const run = (...files) => spawnSync(process.execPath, [script, ...files]);

  assert.equal(run(clean, clean).status, 0);
  // A prohibited name in a later file fails the run as in the first.
  const late = run(clean, clean, planted);
  assert.equal(late.status, 1);
  assert.match(String(late.stderr), /Prohibited symbol: ml_kem::kem::encapsulate/);
});

test("CI checks the native libraries the bindings partition builds", () => {
  const partition = planFor({ partition: "jazz-ffi-bindings" });
  const check = partition.find((item) => item.label === "shipped crypto native symbols");
  assert.ok(check, "the partition must check the native libraries");
  assert.deepEqual(
    [check.executable, ...check.args],
    ["bash", "dev/gates/native-crypto-symbols.sh"],
  );
  const gate = fs.readFileSync(path.join(root, "dev/gates/native-crypto-symbols.sh"), "utf8");
  // jazz-kotlin's and the Swift package's library, and the React Native relay
  // linked as an app links it (with --gc-sections: the staticlib alone keeps
  // every object of its dependencies).
  assert.match(gate, /-p jazz-ffi --lib/);
  assert.match(gate, /-p jazz-native-relay --lib/);
  assert.match(gate, /libjazz_native_relay\.a"[\s\\]*-Wl,--gc-sections/);
  assert.match(
    gate,
    /check-shipped-crypto-symbols\.mjs" \\\n\s+"\$root\/target\/debug\/libjazz_ffi\.so" \\\n\s+"\$output_dir\/jazz-native-relay"\n/,
  );
});

test("the package build checks the published plain WASM module in its own job", () => {
  const workflow = fs.readFileSync(
    path.join(root, ".github/workflows/build-jazz-packages.yml"),
    "utf8",
  );
  const job = workflow.slice(workflow.indexOf("\n  build-wasm-plain:\n"));
  const end = job.indexOf("\n  build-", 1);
  const steps = end === -1 ? job : job.slice(0, end);
  const build = steps.indexOf("run: pnpm --filter jazz-wasm build:plain\n");
  const check = steps.indexOf(
    "run: node dev/gates/check-shipped-crypto-symbols.mjs crates/jazz-wasm/plain/pkg/jazz_wasm_plain_bg.wasm\n",
  );
  const upload = steps.indexOf("name: jazz-wasm-plain-pkg");
  assert.ok(build >= 0, "the build-wasm-plain job builds the plain package");
  assert.ok(check > build, "the build-wasm-plain job checks the module after building it");
  assert.ok(upload > check, "before uploading it");
});

test("the correctness-artifact check covers the plain WASM module too", (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "symbols-snapshot-"));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  const napiGeneration = path.join(dir, "napi");
  fs.mkdirSync(napiGeneration);
  fs.writeFileSync(path.join(napiGeneration, "jazz-napi.linux-x64-gnu.node"), "");
  assert.deepEqual(
    snapshotArtifactPaths({
      wasmPackage: path.join(dir, "wasm"),
      wasmPlainPackage: path.join(dir, "wasm-plain"),
      napiGeneration,
    }),
    [
      path.join(dir, "wasm", "jazz_wasm_bg.wasm"),
      path.join(dir, "wasm-plain", "jazz_wasm_plain_bg.wasm"),
      path.join(napiGeneration, "jazz-napi.linux-x64-gnu.node"),
    ],
  );
});
