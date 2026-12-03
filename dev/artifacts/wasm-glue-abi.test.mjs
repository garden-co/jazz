import assert from "node:assert/strict";
import test from "node:test";
import {
  assertWasmGlueInstantiates,
  verifyWasmGlueAbi,
  verifyWasmGluePairs,
} from "./wasm-glue-abi.mjs";

// A minimal module importing `wbg.__wbg_wasmwrite_new`. This is the import
// that exposed the real stale worker-glue failure; keep the fixture binary so
// the check exercises the browser's actual WebAssembly import parser.
const wasmWithWasmWriteImport = new Uint8Array([
  0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, 0x01, 0x04, 0x01, 0x60, 0x00, 0x00, 0x02, 0x1b,
  0x01, 0x03, 0x77, 0x62, 0x67, 0x13, 0x5f, 0x5f, 0x77, 0x62, 0x67, 0x5f, 0x77, 0x61, 0x73, 0x6d,
  0x77, 0x72, 0x69, 0x74, 0x65, 0x5f, 0x6e, 0x65, 0x77, 0x00, 0x00,
]);

function generatedGlue(imports) {
  return `function __wbg_get_imports() {
    const import0 = { ${imports} };
    return { wbg: import0 };
  }`;
}

test("accepts callable glue in wasm-bindgen's generated import object", () => {
  assert.equal(
    verifyWasmGlueAbi(wasmWithWasmWriteImport, generatedGlue("__wbg_wasmwrite_new: () => {}")),
    null,
  );
});

test("rejects a planted stale glue/WASM pair", () => {
  assert.match(
    verifyWasmGlueAbi(wasmWithWasmWriteImport, generatedGlue("")),
    /wbg\.__wbg_wasmwrite_new/,
  );
});

for (const [name, glue] of [
  ["a comment", generatedGlue("/*\n__wbg_wasmwrite_new: () => {}\n*/")],
  [
    "an unrelated dead object",
    `const dead = { __wbg_wasmwrite_new: () => {} }; ${generatedGlue("")}`,
  ],
  ["a nested dead object", generatedGlue("nested: { __wbg_wasmwrite_new: () => {} }")],
  ["a prefix-only property", generatedGlue("__wbg_wasmwrite_newer: () => {}")],
]) {
  test(`rejects ${name}`, () => {
    assert.match(verifyWasmGlueAbi(wasmWithWasmWriteImport, glue), /wbg\.__wbg_wasmwrite_new/);
  });
}

test("instantiates the generated import object against its binary", async () => {
  await assertWasmGlueInstantiates(
    wasmWithWasmWriteImport,
    generatedGlue("__wbg_wasmwrite_new: () => {}"),
  );
});

// The published broker worker is minified: `__wbg_get_imports` and `import0`
// are renamed, and only the import object's keys and its `__proto__: null`
// opening survive.
function minifiedGlue(imports) {
  return `function a(){let b={__proto__:null,${imports}};return{wbg:b}}`;
}

test("accepts callable glue in a minified import object", () => {
  assert.equal(
    verifyWasmGlueAbi(wasmWithWasmWriteImport, minifiedGlue("__wbg_wasmwrite_new:function(){}")),
    null,
  );
});

test("rejects a stale minified glue/WASM pair", () => {
  assert.match(
    verifyWasmGlueAbi(wasmWithWasmWriteImport, minifiedGlue("__wbg_other_new:()=>{}")),
    /wbg\.__wbg_wasmwrite_new/,
  );
});

test("rejects minified glue with two candidate import objects", () => {
  const glue = `${minifiedGlue("__wbg_wasmwrite_new:()=>{}")}${minifiedGlue("__wbg_wasmwrite_new:()=>{}")}`;
  assert.match(verifyWasmGlueAbi(wasmWithWasmWriteImport, glue), /generated import object/);
});

// The plain build's binary imports from its own module, `./jazz_wasm_plain_bg.js`.
const wasmWithPlainImport = new Uint8Array([
  0x00,
  0x61,
  0x73,
  0x6d,
  0x01,
  0x00,
  0x00,
  0x00,
  0x01,
  0x04,
  0x01,
  0x60,
  0x00,
  0x00,
  0x02,
  0x2f,
  0x01,
  0x17,
  ...new TextEncoder().encode("./jazz_wasm_plain_bg.js"),
  0x13,
  ...new TextEncoder().encode("__wbg_wasmwrite_new"),
  0x00,
  0x00,
]);

test("checks the plain build's glue against the imports of its binary", () => {
  assert.match(
    verifyWasmGlueAbi(wasmWithPlainImport, generatedGlue("")),
    /jazz_wasm_plain_bg\.js\.__wbg_wasmwrite_new/,
  );
  assert.equal(
    verifyWasmGlueAbi(wasmWithPlainImport, generatedGlue("__wbg_wasmwrite_new: () => {}")),
    null,
  );
});

// A module importing one function `name` from module `from`.
function wasmImporting(from, name) {
  const bytes = (text) => [...new TextEncoder().encode(text)];
  const entry = [from.length, ...bytes(from), name.length, ...bytes(name), 0x00, 0x00];
  return new Uint8Array([
    ...[0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00],
    ...[0x01, 0x04, 0x01, 0x60, 0x00, 0x00],
    ...[0x02, entry.length + 1, 0x01, ...entry],
  ]);
}

// The broker worker carries the full and the plain build's glue. The full
// glue has every import name the plain binary takes (and more), so names alone
// do not pair them: each object is passed as its own module.
const full = { label: "full", bytes: wasmImporting("./jazz_wasm_bg.js", "__wbg_push_aa") };
const plain = { label: "plain", bytes: wasmImporting("./jazz_wasm_plain_bg.js", "__wbg_push_aa") };
const keyedGlue = (module, imports) =>
  `function a(){return{__proto__:null,${JSON.stringify(module)}:{__proto__:null,${imports}}}}`;
const twoGlues =
  keyedGlue("./jazz_wasm_bg.js", "__wbg_push_aa:()=>{},__wbg_more:()=>{}") +
  keyedGlue("./jazz_wasm_plain_bg.js", "__wbg_push_aa:()=>{}");

test("pairs each binary with exactly one glue in a bundle that carries two", () => {
  assert.equal(verifyWasmGluePairs([full, plain], twoGlues), null);
});

test("rejects a bundle whose two glues serve one binary and not the other", () => {
  const twoFull =
    keyedGlue("./jazz_wasm_bg.js", "__wbg_push_aa:()=>{}") +
    keyedGlue("./jazz_wasm_bg.js", "__wbg_push_aa:()=>{}");
  assert.match(
    verifyWasmGluePairs([full, plain], twoFull),
    /full binary is served by 2 of the bundle's import objects/,
  );
  // The full glue does not serve the plain binary, though it has its imports' names.
  const wrongPlain =
    keyedGlue("./jazz_wasm_bg.js", "__wbg_push_aa:()=>{}") +
    keyedGlue("./jazz_wasm_plain_bg.js", "__wbg_other:()=>{}");
  assert.match(
    verifyWasmGluePairs([full, plain], wrongPlain),
    /plain binary is served by 0 of the bundle's import objects/,
  );
});

test("rejects a bundle with a glue missing", () => {
  assert.match(
    verifyWasmGluePairs([full, plain], keyedGlue("./jazz_wasm_bg.js", "__wbg_push_aa:()=>{}")),
    /1 wasm-bindgen import objects for 2 binaries/,
  );
});

test("instantiates the plain build's glue, whose imports come from its own module", async () => {
  const glue = `function __wbg_get_imports() {
    const import0 = { __wbg_push_aa: () => {} };
    return { "./jazz_wasm_plain_bg.js": import0 };
  }`;
  await assertWasmGlueInstantiates(plain.bytes, glue);
  // The full build's glue cannot instantiate the plain binary.
  await assert.rejects(
    assertWasmGlueInstantiates(plain.bytes, glue.replace("jazz_wasm_plain_bg", "jazz_wasm_bg")),
    /could not instantiate its binary/,
  );
});
