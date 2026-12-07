#!/usr/bin/env node
// Check the post-quantum code linked into a shipped build: the function names
// of a WASM module and the defined symbols of an unstripped native library or
// executable. Two things must not ship by accident:
// - post-quantum end-to-end encryption (ML-KEM, X-Wing), until it ships on
//   purpose;
// - SLH-DSA's SHAKE parameter sets. jazz-e2ee depends on `slh-dsa` (and
//   `fips205`), which carry SHAKE sets no build may use; only dead-code
//   elimination keeps them out, so this checks the linked result.
// ML-DSA is allowed, with the SHAKE and Keccak code it links: device accounts
// sign in with an ML-DSA-65 + Ed25519 composite key.
//
//   check-shipped-crypto-symbols.mjs [--list] FILE...
//   check-shipped-crypto-symbols.mjs [--list] --correctness-artifacts
//
// Each FILE is a WASM module (by its magic number) or a native library or
// executable (read with nm). The package build checks the published modules
// with the first form; CI checks the native libraries with it too
// (dev/gates/native-crypto-symbols.sh). The second form checks the WASM module
// and Node binding of the sealed correctness artifacts the TypeScript
// partitions build.
import { spawn } from "node:child_process";
import { once } from "node:events";
import { readdirSync, readFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { functionNames } from "../artifacts/wasm-names.mjs";
import { verifyCorrectnessArtifactProducer } from "../artifacts/correctness-artifact-producer.mjs";

// Post-quantum key exchange (ML-KEM, its Kyber name, X-Wing), and SLH-DSA's
// SHAKE parameter sets: `slh_dsa::hashes::shake::Shake128f` and the like,
// fips205's `slh_dsa_shake_128s` modules, or the bare set names. TLS
// handshakes mention "shake" too, and are not SLH-DSA.
const prohibited = [
  /ml[-_]?kem|kyber/i,
  /x[-_]?wing/i,
  /slh[-_]?dsa.*(?<!hand)shake|(?<!hand)shake.*slh[-_]?dsa/i,
  /\bShake(?:128|192|256)[sf]\b/,
];

export function isProhibitedSymbol(symbol) {
  return prohibited.some((pattern) => pattern.test(symbol));
}

/** The WASM modules and Node binding of the verified sealed correctness artifacts. */
export function correctnessArtifactPaths(root) {
  return snapshotArtifactPaths(verifyCorrectnessArtifactProducer(root).snapshot);
}

/** The full and plain WASM modules and the Node binding of a sealed snapshot. */
export function snapshotArtifactPaths(snapshot) {
  const bindings = readdirSync(snapshot.napiGeneration).filter((name) => name.endsWith(".node"));
  if (bindings.length !== 1)
    throw new Error(`Expected one Node binding in ${snapshot.napiGeneration}: ${bindings}`);
  return [
    join(snapshot.wasmPackage, "jazz_wasm_bg.wasm"),
    join(snapshot.wasmPlainPackage, "jazz_wasm_plain_bg.wasm"),
    join(snapshot.napiGeneration, bindings[0]),
  ];
}

const isWasm = (bytes) =>
  bytes.length >= 4 &&
  bytes[0] === 0 &&
  bytes[1] === 0x61 &&
  bytes[2] === 0x73 &&
  bytes[3] === 0x6d;

async function nativeSymbols(path, inspect) {
  const nm = spawn("nm", ["-C", "--defined-only", path], {
    stdio: ["ignore", "pipe", "inherit"],
  });
  const lines = createInterface({ input: nm.stdout });
  let count = 0;
  lines.on("line", (symbol) => {
    inspect(symbol);
    count++;
  });
  const [code] = await once(nm, "close");
  if (code !== 0 || !count) throw new Error(`Could not read symbols from ${path}`);
  return count;
}

async function main(argv) {
  const { values, positionals } = parseArgs({
    args: argv,
    options: { list: { type: "boolean" }, "correctness-artifacts": { type: "boolean" } },
    allowPositionals: true,
  });
  const usage =
    "Usage: check-shipped-crypto-symbols.mjs [--list] (FILE... | --correctness-artifacts)";
  if (values["correctness-artifacts"] ? positionals.length !== 0 : positionals.length < 1)
    throw new Error(usage);
  const files = values["correctness-artifacts"]
    ? correctnessArtifactPaths(resolve(fileURLToPath(new URL("../..", import.meta.url))))
    : positionals;

  function inspect(symbol) {
    if (values.list) console.log(symbol);
    if (isProhibitedSymbol(symbol)) {
      console.error(`Prohibited symbol: ${symbol}`);
      process.exitCode = 1;
    }
  }

  for (const file of files) {
    const bytes = readFileSync(file);
    if (isWasm(bytes)) {
      const names = functionNames(bytes);
      if (!names.length) throw new Error(`No function names in ${file}`);
      for (const name of names) inspect(name);
      console.log(`${file}: ${names.length} function names`);
    } else {
      console.log(`${file}: ${await nativeSymbols(file, inspect)} symbols`);
    }
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  try {
    await main(process.argv.slice(2));
  } catch (error) {
    console.error(error.message);
    process.exitCode = 1;
  }
}
