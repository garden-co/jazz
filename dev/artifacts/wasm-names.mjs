#!/usr/bin/env node
// Shrink the browser WASM's name section without losing function names.
//
// Release builds keep the name section (`wasm-opt -g`) so stack traces and
// profiles show Rust function names. Those names carry hashes that name
// nothing a reader can use: the legacy mangling's suffix
// (`jazz_db::db::Db::insert::h1f0c…`), or, with v0 mangling, a disambiguator
// after every crate name (`jazz_db[405d24ad9e1d6810]::db::Db>::insert`).
// Gzip and Brotli compress them poorly. This drops only those hashes; every
// name stays readable. Names may then repeat (one per monomorphization, or
// one per version of a crate), which the name section allows.
import { readFileSync, writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

const LEGACY_HASH_SUFFIX = /::h[0-9a-f]{16}$/;
// A v0 crate disambiguator: a non-zero 64-bit value printed as lowercase hex
// without leading zeros (1 to 16 digits), after a crate name and before its
// path (rustc-demangle's `print_path`, crate root). A repeat marker such as
// `[1]` at the end of a name is not followed by `::` and is kept.
const CRATE_DISAMBIGUATOR = /(?<=[A-Za-z0-9_])\[[1-9a-f][0-9a-f]{0,15}\](?=::)/g;
const CUSTOM_SECTION = 0;
const FUNCTION_NAMES = 1;

function readU32(bytes, offset) {
  let value = 0;
  let shift = 0;
  for (;;) {
    if (offset >= bytes.length) throw new Error("truncated LEB128 in WASM module");
    const byte = bytes[offset++];
    value += (byte & 0x7f) * 2 ** shift;
    shift += 7;
    if (byte < 0x80) return [value, offset];
    if (shift > 28) throw new Error("LEB128 value exceeds u32 in WASM module");
  }
}

function writeU32(value) {
  const out = [];
  do {
    let byte = value & 0x7f;
    value = Math.floor(value / 128);
    if (value) byte |= 0x80;
    out.push(byte);
  } while (value);
  return Uint8Array.from(out);
}

function concat(parts) {
  const out = new Uint8Array(parts.reduce((total, part) => total + part.length, 0));
  let offset = 0;
  for (const part of parts) {
    out.set(part, offset);
    offset += part.length;
  }
  return out;
}

function stripFunctionNames(subsection) {
  const decoder = new TextDecoder("utf-8", { fatal: true });
  const encoder = new TextEncoder();
  let [count, offset] = readU32(subsection, 0);
  const parts = [writeU32(count)];
  while (count--) {
    let index, length;
    [index, offset] = readU32(subsection, offset);
    [length, offset] = readU32(subsection, offset);
    if (offset + length > subsection.length) throw new Error("truncated function name");
    const name = decoder.decode(subsection.subarray(offset, offset + length));
    offset += length;
    const stripped = encoder.encode(
      name.replace(LEGACY_HASH_SUFFIX, "").replace(CRATE_DISAMBIGUATOR, ""),
    );
    parts.push(writeU32(index), writeU32(stripped.length), stripped);
  }
  if (offset !== subsection.length) throw new Error("malformed function-name subsection");
  return concat(parts);
}

function stripNameSection(payload, nameEnd) {
  const parts = [payload.subarray(0, nameEnd)];
  let offset = nameEnd;
  while (offset < payload.length) {
    const id = payload[offset];
    const [size, start] = readU32(payload, offset + 1);
    if (start + size > payload.length) throw new Error("truncated name subsection");
    let body = payload.subarray(start, start + size);
    if (id === FUNCTION_NAMES) body = stripFunctionNames(body);
    parts.push(Uint8Array.of(id), writeU32(body.length), body);
    offset = start + size;
  }
  return concat(parts);
}

/** Return `module` with Rust symbol hashes removed from function names. */
export function stripSymbolHashes(module) {
  const bytes = module instanceof Uint8Array ? module : new Uint8Array(module);
  const parts = [bytes.subarray(0, 8)];
  let offset = 8;
  while (offset < bytes.length) {
    const id = bytes[offset];
    const [size, start] = readU32(bytes, offset + 1);
    if (start + size > bytes.length) throw new Error("truncated section in WASM module");
    let payload = bytes.subarray(start, start + size);
    if (id === CUSTOM_SECTION) {
      const [nameLength, nameStart] = readU32(payload, 0);
      const nameEnd = nameStart + nameLength;
      if (new TextDecoder().decode(payload.subarray(nameStart, nameEnd)) === "name")
        payload = stripNameSection(payload, nameEnd);
    }
    parts.push(Uint8Array.of(id), writeU32(payload.length), payload);
    offset = start + size;
  }
  return concat(parts);
}

/** The function names in `module`'s name section, in subsection order. */
export function functionNames(module) {
  const bytes = module instanceof Uint8Array ? module : new Uint8Array(module);
  const decoder = new TextDecoder("utf-8", { fatal: true });
  const names = [];
  let offset = 8;
  while (offset < bytes.length) {
    const id = bytes[offset];
    const [size, start] = readU32(bytes, offset + 1);
    if (start + size > bytes.length) throw new Error("truncated section in WASM module");
    const payload = bytes.subarray(start, start + size);
    offset = start + size;
    if (id !== CUSTOM_SECTION) continue;
    const [nameLength, nameStart] = readU32(payload, 0);
    const nameEnd = nameStart + nameLength;
    if (decoder.decode(payload.subarray(nameStart, nameEnd)) !== "name") continue;
    let sub = nameEnd;
    while (sub < payload.length) {
      const subId = payload[sub];
      const [subSize, subStart] = readU32(payload, sub + 1);
      if (subStart + subSize > payload.length) throw new Error("truncated name subsection");
      if (subId === FUNCTION_NAMES) {
        const body = payload.subarray(subStart, subStart + subSize);
        let [count, at] = readU32(body, 0);
        while (count--) {
          let length;
          [, at] = readU32(body, at);
          [length, at] = readU32(body, at);
          if (at + length > body.length) throw new Error("truncated function name");
          names.push(decoder.decode(body.subarray(at, at + length)));
          at += length;
        }
      }
      sub = subStart + subSize;
    }
  }
  return names;
}

// SQLite extensions the browser build compiles out
// (vendor/sqlite-wasm-rs/JAZZ_PATCH.md), by their C function-name prefixes.
// dbstat and sqlite_stmt use generic prefixes (ANALYZE has `statInit`), so
// they match exact names.
const OMITTED_SQLITE_EXTENSION =
  /^(sqlite3Fts5|fts5|sqlite3Rtree|rtree|sqlite3session|sqlite3changeset|sqlite3changegroup|sqlite3rebaser|dbpage|bytecodevtab)|^(statConnect|statBestIndex|stmtConnect|stmtBestIndex)$/;

/**
 * Throw when `module` still links a SQLite extension the browser build
 * omits. Needs the name section, which release builds keep (`wasm-opt -g`).
 */
export function assertNoOmittedSqliteExtensions(module) {
  const names = functionNames(module);
  if (!names.length) throw new Error("WASM module has no function names to check");
  const found = names.filter((name) => OMITTED_SQLITE_EXTENSION.test(name));
  if (found.length)
    throw new Error(
      `WASM links omitted SQLite extensions (${found.length} functions, e.g. ${found.slice(0, 3).join(", ")}); see vendor/sqlite-wasm-rs/JAZZ_PATCH.md`,
    );
}

// What only jazz-wasm's backend build (`--features backend`,
// crates/jazz-wasm/src/backend.rs) exports, by wasm-bindgen's export names
// (`wasmdb_serveThinTransaction`, `__wbg_wasmthinrouter_free`, ...). The
// browser build leaves it out so browsers never download it.
const BACKEND_EXPORT =
  /serveThinTransaction|releaseThinTransactions|admitLocalFirstSession|wasmdb_waitForSync|wasmdb_sessionRow|wasmthinrouter|wasmthinstep|loadBackendApp/i;

/** Throw when `module` (the browser build) exports what only the backend build has. */
export function assertNoBackendExports(module) {
  const found = WebAssembly.Module.exports(new WebAssembly.Module(module))
    .map(({ name }) => name)
    .filter((name) => BACKEND_EXPORT.test(name));
  if (found.length)
    throw new Error(
      `the browser WASM exports the backend's ${found.join(", ")}; it belongs behind jazz-wasm's \`backend\` feature (backend/pkg)`,
    );
}

// What only jazz-wasm's `e2ee-client` feature (crates/jazz-wasm/src/encryption.rs)
// exports, by wasm-bindgen's export names (`__wbg_encryptionruntime_free`,
// `wasmdb_openMemoryEncrypted`, `wasmdb_encryptionCall`, ...). The plain build
// leaves it out so apps that declare no encryption never download it.
const ENCRYPTION_EXPORT =
  /encryptionruntime|openMemoryEncrypted|openMemoryKeyless|openMemoryAsBackendKeyless|wasmdb_encryption|takeEncryptionReports/i;

/** Throw when `module` (the plain browser build) exports the encryption runtime. */
export function assertNoEncryptionExports(module) {
  const found = WebAssembly.Module.exports(new WebAssembly.Module(module))
    .map(({ name }) => name)
    .filter((name) => ENCRYPTION_EXPORT.test(name));
  if (found.length)
    throw new Error(
      `the plain browser WASM exports the encryption runtime's ${found.join(", ")}; it belongs behind jazz-wasm's \`e2ee-client\` feature`,
    );
}

/** Rewrite the WASM file at `path` in place. */
export function stripSymbolHashesInFile(path) {
  writeFileSync(path, stripSymbolHashes(readFileSync(path)));
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const paths = process.argv.slice(2);
  if (!paths.length) throw new Error("usage: wasm-names.mjs FILE.wasm...");
  for (const path of paths) stripSymbolHashesInFile(path);
}
