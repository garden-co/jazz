/**
 * wasm-bindgen emits the JavaScript import object and its companion `.wasm`
 * together. A worker bundle may copy the binary separately, so verify both
 * the generated import-object shape and (at bundle time) a real instantiation
 * before we publish either artifact.
 */
function matchingBrace(source, opening) {
  let depth = 0;
  let quote = null;
  for (let index = opening; index < source.length; index++) {
    const character = source[index];
    const next = source[index + 1];
    if (quote) {
      if (character === "\\") index++;
      else if (character === quote) quote = null;
      continue;
    }
    if (character === '"' || character === "'" || character === "`") {
      quote = character;
      continue;
    }
    if (character === "/" && next === "/") {
      index = source.indexOf("\n", index + 2);
      if (index === -1) return -1;
      continue;
    }
    if (character === "/" && next === "*") {
      index = source.indexOf("*/", index + 2);
      if (index === -1) return -1;
      index++;
      continue;
    }
    if (character === "{") depth++;
    else if (character === "}" && --depth === 0) return index;
  }
  return -1;
}

/**
 * The `import0` literal in glue whose identifiers a minifier renamed (the
 * published broker worker). Its keys survive minification, and wasm-bindgen
 * opens it with `__proto__: null` followed by its first import.
 */
function minifiedImportObjects(glueSource) {
  return minifiedImportObjectsByModule(glueSource).map(({ body }) => body);
}

/**
 * The minified import objects with the module each is passed as, when the
 * glue names it beside the object (`"./jazz_wasm_plain_bg.js":{__proto__:null,...}`).
 */
function minifiedImportObjectsByModule(glueSource) {
  const objects = [];
  for (const match of glueSource.matchAll(/\{\s*__proto__\s*:\s*null\s*,\s*(?=__wbg)/g)) {
    const closing = matchingBrace(glueSource, match.index);
    if (closing === -1) continue;
    const module = /["'](\.\/[A-Za-z0-9_]+_bg\.js)["']\s*:\s*$/.exec(
      glueSource.slice(Math.max(0, match.index - 80), match.index),
    )?.[1];
    objects.push({ module: module ?? null, body: glueSource.slice(match.index + 1, closing) });
  }
  return objects;
}

function generatedImportObject(glueSource) {
  const functionStart = glueSource.indexOf("function __wbg_get_imports()");
  if (functionStart === -1) {
    const objects = minifiedImportObjects(glueSource);
    return objects.length === 1 ? objects[0] : null;
  }
  const functionOpening = glueSource.indexOf("{", functionStart);
  const functionEnd = matchingBrace(glueSource, functionOpening);
  if (functionEnd === -1) return null;
  const body = glueSource.slice(functionOpening + 1, functionEnd);
  const objectMatch = /(?:const|let|var)\s+import0\s*=\s*{/.exec(body);
  if (!objectMatch) return null;
  const opening = functionOpening + 1 + objectMatch.index + objectMatch[0].lastIndexOf("{");
  const closing = matchingBrace(glueSource, opening);
  return closing === -1 ? null : glueSource.slice(opening + 1, closing);
}

function callableImportNames(importObject) {
  const names = new Set();
  const callableProperty =
    /([A-Za-z_$][\w$]*)\s*:\s*(?:async\s+)?(?:function\b|(?:\([^)]*\)|[A-Za-z_$][\w$]*)\s*=>)/y;
  // wasm-bindgen emits object properties, not assignments. Scan only
  // top-level properties of its `import0` literal: a name in a comment, a
  // nested dead object, or a longer property name must not satisfy the ABI.
  let depth = 0;
  let quote = null;
  for (let index = 0; index < importObject.length; index++) {
    const character = importObject[index];
    const next = importObject[index + 1];
    if (quote) {
      if (character === "\\") index++;
      else if (character === quote) quote = null;
      continue;
    }
    if (character === '"' || character === "'" || character === "`") {
      quote = character;
      continue;
    }
    if (character === "/" && next === "/") {
      index = importObject.indexOf("\n", index + 2);
      if (index === -1) break;
      continue;
    }
    if (character === "/" && next === "*") {
      index = importObject.indexOf("*/", index + 2);
      if (index === -1) break;
      index++;
      continue;
    }
    if ("{([".includes(character)) {
      depth++;
      continue;
    }
    if ("})]".includes(character)) {
      depth--;
      continue;
    }
    if (depth === 0 && (index === 0 || !/[\w$]/.test(importObject[index - 1]))) {
      callableProperty.lastIndex = index;
      const match = callableProperty.exec(importObject);
      if (match) names.add(match[1]);
    }
  }
  return names;
}

// The imports of a binary given as bytes or as an already compiled module, so
// a caller that compiled it once does not compile it again for each check.
function wasmImports(wasm) {
  return WebAssembly.Module.imports(
    wasm instanceof WebAssembly.Module ? wasm : new WebAssembly.Module(wasm),
  );
}

export function verifyWasmGlueAbi(wasm, glueSource) {
  let imports;
  try {
    imports = wasmImports(wasm);
  } catch (error) {
    return `invalid WASM binary: ${error.message}`;
  }

  const importObject = generatedImportObject(glueSource);
  if (!importObject) return "WASM glue does not expose wasm-bindgen's generated import object";

  const missing = missingImports(imports, importObject);
  return missing.length ? `WASM glue is missing required imports: ${missing.join(", ")}` : null;
}

// wasm-bindgen's JS imports: `wbg`, or the glue's own module, `./jazz_wasm_bg.js`
// or the plain build's `./jazz_wasm_plain_bg.js`.
const isGlueImport = (entry) =>
  entry.kind === "function" &&
  (entry.module === "wbg" || /^\.\/jazz_wasm(?:_plain)?_bg\.js$/.test(entry.module));

function missingImports(imports, importObject) {
  const callable = callableImportNames(importObject);
  return imports
    .filter((entry) => isGlueImport(entry) && !callable.has(entry.name))
    .map((entry) => `${entry.module}.${entry.name}`);
}

/**
 * Check a minified bundle that carries several glues (the broker worker holds
 * the full and the plain build's): each binary must be served by exactly one
 * of its import objects, and no two binaries by the same one. An object serves
 * a binary when it has every import the binary takes from its glue, under the
 * module the binary imports them from. `builds` is `[{ label, bytes }]`, where
 * `bytes` may also be the binary's compiled `WebAssembly.Module`.
 */
export function verifyWasmGluePairs(builds, bundleSource) {
  const objects = minifiedImportObjectsByModule(bundleSource);
  if (objects.length !== builds.length)
    return `the bundle has ${objects.length} wasm-bindgen import objects for ${builds.length} binaries`;
  const used = new Set();
  for (const { label, bytes } of builds) {
    let imports;
    try {
      imports = wasmImports(bytes);
    } catch (error) {
      return `invalid ${label} WASM binary: ${error.message}`;
    }
    const module = imports.find((entry) => isGlueImport(entry) && entry.module !== "wbg")?.module;
    const matching = objects
      .map(({ module: objectModule, body }, index) =>
        (objectModule && objectModule !== module) || missingImports(imports, body).length
          ? -1
          : index,
      )
      .filter((index) => index !== -1);
    if (matching.length !== 1)
      return `the ${label} binary is served by ${matching.length} of the bundle's import objects, expected exactly one`;
    if (used.has(matching[0]))
      return `the ${label} binary shares its import object with another binary`;
    used.add(matching[0]);
  }
  return null;
}

export function assertWasmGluePairs(builds, bundleSource) {
  const problem = verifyWasmGluePairs(builds, bundleSource);
  if (problem) throw new Error(problem);
}

export function assertWasmGlueAbi(wasm, glueSource) {
  const problem = verifyWasmGlueAbi(wasm, glueSource);
  if (problem) throw new Error(problem);
}

/**
 * Evaluate the emitted self-contained worker as ESM, retrieve the exact
 * wasm-bindgen import object it constructs, and instantiate its adjacent
 * binary. This is intentionally a build-time check: the source was just
 * emitted by esbuild and no application code has run yet.
 */
export async function assertWasmGlueInstantiates(wasm, glueSource) {
  assertWasmGlueAbi(wasm, glueSource);
  try {
    const source = `${glueSource}\nexport { __wbg_get_imports as __jazz_wasm_imports };`;
    const url = `data:text/javascript;base64,${Buffer.from(source).toString("base64")}`;
    const worker = await import(url);
    await WebAssembly.instantiate(wasm, worker.__jazz_wasm_imports());
  } catch (error) {
    throw new Error(`WASM glue could not instantiate its binary: ${error.message}`);
  }
}
