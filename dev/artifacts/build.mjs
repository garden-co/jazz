#!/usr/bin/env node
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import {
  existsSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  renameSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { fileURLToPath } from "node:url";
import { basename, delimiter, join, relative, resolve } from "node:path";
import {
  artifactExtraFeatures,
  nativeArtifactFingerprint,
  verifyManifest,
  writeManifest,
} from "./provenance.mjs";
import {
  acquireArtifactBuildLock,
  artifactLockPath,
  verifyArtifactBuildLease,
} from "../gates/build-test-artifacts.mjs";
import {
  assertNoBackendExports,
  assertNoEncryptionExports,
  assertNoOmittedSqliteExtensions,
  stripSymbolHashesInFile,
} from "./wasm-names.mjs";
import { wasmOptBinDir } from "./wasm-opt.mjs";
import { wasmBuildEnvironment } from "./wasm-toolchain.mjs";
import { nativeBuildCache } from "./native-build-cache.mjs";

const root = resolve(fileURLToPath(new URL(".", import.meta.url)), "../..");
/**
 * The two browser builds of jazz-wasm. `wasm` has the crate's default
 * features, end-to-end encryption included; `wasm-plain` leaves encryption
 * out, for apps whose schema declares none. Each is a separate package
 * directory with its own file names and sealed manifest.
 */
export const wasmBuilds = {
  wasm: { packageDir: "pkg", outName: "jazz_wasm", cargoFeatureArgs: [] },
  "wasm-plain": {
    packageDir: "plain/pkg",
    outName: "jazz_wasm_plain",
    cargoFeatureArgs: [
      "--no-default-features",
      "--features",
      "console_error_panic_hook,transport-compression-ruzstd",
    ],
  },
};
/** The files one complete package of the given build holds. */
export const wasmPackageFilesFor = (kind = "wasm") => {
  const { outName } = wasmBuilds[kind];
  return [
    `${outName}_bg.wasm`,
    `${outName}_bg.wasm.d.ts`,
    `${outName}.d.ts`,
    `${outName}.js`,
    "package.json",
    ".jazz-artifact-manifest.json",
  ];
};
// Browser releases link the whole engine with fat LTO in one codegen unit.
// That removes duplicate generic instantiations across crates: about 28%
// smaller raw and 22% smaller gzip, with no measured read/write slowdown.
// jazz-wasm, the final crate, is built for size: its opt-level picks the
// whole LTO pipeline, which makes the bundle about 9% smaller gzip for
// IndexedDB reads up to 7% slower. Native release builds are unaffected.
// jazz-e2ee-client instantiates the database core as well, so it needs the
// same opt-level: LTO only merges copies that were compiled alike, and the
// encrypted engine would otherwise hold that core twice.
const wasmReleaseCargoArgs = [
  "--config",
  'profile.release.lto="fat"',
  "--config",
  "profile.release.codegen-units=1",
  "--config",
  'profile.release.package.jazz-wasm.opt-level="s"',
  "--config",
  'profile.release.package.jazz-e2ee-client.opt-level="s"',
];
/** wasm-pack's command, its arguments and cargo's, for each profile of a browser build. */
export const wasmBuildCommands = (kind) => {
  const { outName, cargoFeatureArgs } = wasmBuilds[kind];
  // The full build keeps wasm-pack's default name (the crate's).
  const name = kind === "wasm" ? [] : ["--out-name", outName];
  const pack = (flag) => ["build", "crates/jazz-wasm", "--target", "web", flag, ...name];
  return {
    fast: ["wasm-pack", pack("--dev"), cargoFeatureArgs],
    release: ["wasm-pack", pack("--release"), [...cargoFeatureArgs, ...wasmReleaseCargoArgs]],
    profiling: ["wasm-pack", pack("--profiling"), cargoFeatureArgs],
  };
};
const commands = {
  wasm: wasmBuildCommands("wasm"),
  "wasm-plain": wasmBuildCommands("wasm-plain"),
  napi: {
    debug: ["pnpm", ["--dir", "crates/jazz-napi", "exec", "napi", "build", "--platform"]],
    release: [
      "pnpm",
      ["--dir", "crates/jazz-napi", "exec", "napi", "build", "--platform", "--release"],
    ],
    perf: [
      "pnpm",
      ["--dir", "crates/jazz-napi", "exec", "napi", "build", "--platform", "--profile", "perf"],
    ],
  },
};
const napiBindingForTarget = {
  "x86_64-unknown-linux-gnu": "jazz-napi.linux-x64-gnu.node",
  "aarch64-unknown-linux-gnu": "jazz-napi.linux-arm64-gnu.node",
  "x86_64-pc-windows-msvc": "jazz-napi.win32-x64-msvc.node",
  "x86_64-apple-darwin": "jazz-napi.darwin-x64.node",
  "aarch64-apple-darwin": "jazz-napi.darwin-arm64.node",
};
const hostTarget = {
  "linux-x64": "x86_64-unknown-linux-gnu",
  "linux-arm64": "aarch64-unknown-linux-gnu",
  "win32-x64": "x86_64-pc-windows-msvc",
  "darwin-x64": "x86_64-apple-darwin",
  "darwin-arm64": "aarch64-apple-darwin",
}[`${process.platform}-${process.arch}`];
export const wasmPackageFiles = wasmPackageFilesFor("wasm");
const hash = (path) => createHash("sha256").update(readFileSync(path)).digest("hex");
const journalPath = (dir) => join(dir, ".pkg-transaction.json");

export function createWasmPackageStage(rootDir = root, profile = "release", kind = "wasm") {
  const crateDir = join(rootDir, "crates", "jazz-wasm");
  // The stage sits beside the package it replaces, so publishing is a rename.
  const packageDir = resolve(crateDir, wasmBuilds[kind].packageDir, "..");
  mkdirSync(packageDir, { recursive: true });
  const path = mkdtempSync(join(packageDir, `.pkg-stage-${profile}-`));
  // wasm-pack resolves --out-dir against the crate.
  return { path, outDir: relative(crateDir, path).replaceAll("\\", "/") };
}
export function assertCompleteWasmPackage(path, wasmPackageFiles = wasmPackageFilesFor("wasm")) {
  if (!existsSync(path) || !lstatSync(path).isDirectory() || lstatSync(path).isSymbolicLink())
    throw new Error(`WASM build package directory is not a real directory (${basename(path)})`);
  const invalid = wasmPackageFiles.filter((file) => {
    const candidate = join(path, file);
    return (
      !existsSync(candidate) || !lstatSync(candidate).isFile() || lstatSync(candidate).size === 0
    );
  });
  if (invalid.length)
    throw new Error(
      `WASM build produced an incomplete staged package (${basename(path)}; invalid ${invalid.join(", ")})`,
    );
  return Object.fromEntries(wasmPackageFiles.map((file) => [file, hash(join(path, file))]));
}
function readJournal(path) {
  if (!existsSync(path)) return undefined;
  try {
    return JSON.parse(readFileSync(path, "utf8"));
  } catch (error) {
    throw new Error(`WASM package transaction journal is unreadable: ${error.message}`);
  }
}
function writeJournal(path, value) {
  const temporary = `${path}.${process.pid}.tmp`;
  writeFileSync(temporary, `${JSON.stringify(value)}\n`, { mode: 0o600 });
  renameSync(temporary, path);
}
function matches(path, hashes, files) {
  try {
    const actual = assertCompleteWasmPackage(path, files);
    return Object.entries(hashes).every(([file, value]) => actual[file] === value);
  } catch {
    return false;
  }
}
function inheritedArtifactLease() {
  const token = process.env.JAZZ_ARTIFACT_BUILD_LEASE;
  const lockPath = process.env.JAZZ_ARTIFACT_BUILD_LOCK_PATH;
  if (!token && !lockPath) return undefined;
  return verifyArtifactBuildLease({ token, lockPath });
}
function acquireArtifactLease() {
  const inherited = inheritedArtifactLease();
  if (inherited) return { lease: inherited };
  // Direct producers are command-line entrypoints; a short synchronous wait is
  // preferable to failing a valid concurrent `pnpm build:core` invocation.
  const deadline = Date.now() + 60_000;
  for (;;) {
    try {
      const lock = acquireArtifactBuildLock(artifactLockPath(root));
      return {
        lease: { token: lock.token, lockPath: lock.lockPath },
        release: () => lock.release(),
      };
    } catch (error) {
      if (!String(error.message).includes("active artifact lock") || Date.now() >= deadline)
        throw error;
      Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 25);
    }
  }
}
function journalChild(packageDir, name, prefix) {
  if (
    typeof name !== "string" ||
    name.includes("/") ||
    name.includes("\\") ||
    !name.startsWith(prefix)
  )
    throw new Error(`WASM package transaction journal has unsafe ${prefix} path`);
  const path = resolve(packageDir, name);
  if (resolve(path, "..") !== resolve(packageDir))
    throw new Error(`WASM package transaction journal ${prefix} is outside its package directory`);
  return path;
}
function realDirectory(path, label, { required = false } = {}) {
  if (!existsSync(path)) {
    if (required) throw new Error(`WASM package transaction ${label} is missing`);
    return false;
  }
  const stat = lstatSync(path);
  if (!stat.isDirectory() || stat.isSymbolicLink())
    throw new Error(`WASM package transaction ${label} must be a real directory`);
  return true;
}
function validateJournal(journal, wasmPackageFiles) {
  if (
    !journal ||
    journal.schema !== 1 ||
    typeof journal.hadCurrent !== "boolean" ||
    !["prepared", "old-moved", "new-published"].includes(journal.state)
  )
    throw new Error("WASM package transaction journal has an invalid shape");
  if (
    !journal.hashes ||
    typeof journal.hashes !== "object" ||
    Object.keys(journal.hashes).length !== wasmPackageFiles.length ||
    wasmPackageFiles.some((file) => !/^[a-f0-9]{64}$/.test(journal.hashes[file] ?? ""))
  )
    throw new Error("WASM package transaction journal has invalid generation hashes");
}
/** Recover an interrupted old→new directory swap. Must run while holding the clone lock. */
export function recoverWasmPackageTransaction(packageDir, files = wasmPackageFilesFor("wasm")) {
  const journal = readJournal(journalPath(packageDir));
  if (!journal) return;
  validateJournal(journal, files);
  const pkg = join(packageDir, "pkg");
  const stage = journalChild(packageDir, journal.stage, ".pkg-stage-");
  const backup = journal.backup
    ? journalChild(packageDir, journal.backup, ".pkg-backup-")
    : undefined;
  try {
    realDirectory(pkg, "pkg");
    realDirectory(stage, "stage");
    if (backup) realDirectory(backup, "backup");
    if (existsSync(pkg) && matches(pkg, journal.hashes, files)) {
      if (backup && existsSync(backup)) rmSync(backup, { recursive: true, force: true });
    }
    // `prepared` is journaled before the first rename. A crash here leaves the
    // complete prior pkg in place and no backup; do not mistake it for loss.
    else if (
      journal.state === "prepared" &&
      journal.hadCurrent &&
      existsSync(pkg) &&
      (!backup || !existsSync(backup))
    ) {
      // Retain old pkg; only the uncommitted stage/journal are discarded below.
    } else if (backup && existsSync(backup)) {
      if (existsSync(pkg)) rmSync(pkg, { recursive: true, force: true });
      renameSync(backup, pkg);
    } else if (journal.hadCurrent)
      throw new Error("old package is absent and no recoverable backup remains");
    if (existsSync(stage)) rmSync(stage, { recursive: true, force: true });
    rmSync(journalPath(packageDir), { force: true });
  } catch (error) {
    throw new Error(`WASM package transaction recovery failed: ${error.message}`);
  }
}
/** Publish one complete generation; readers see old, missing, or new, never mixed files. */
export function publishWasmPackage(
  stagePath,
  packagePath,
  { profile = "release", lease = undefined, files = wasmPackageFilesFor("wasm") } = {},
) {
  const packageDir = resolve(packagePath, "..");
  const held = lease ? { lease: verifyArtifactBuildLease(lease) } : acquireArtifactLease();
  try {
    recoverWasmPackageTransaction(packageDir, files);
    realDirectory(stagePath, "stage", { required: true });
    realDirectory(packagePath, "pkg");
    const hashes = assertCompleteWasmPackage(stagePath, files);
    const backupPath = join(
      packageDir,
      `.pkg-backup-${process.pid}-${Date.now()}-${Math.random().toString(36).slice(2)}`,
    );
    const transaction = {
      schema: 1,
      profile,
      stage: basename(stagePath),
      backup: basename(backupPath),
      hadCurrent: existsSync(packagePath),
      hashes,
      state: "prepared",
    };
    writeJournal(journalPath(packageDir), transaction);
    if (transaction.hadCurrent) renameSync(packagePath, backupPath);
    transaction.state = "old-moved";
    writeJournal(journalPath(packageDir), transaction);
    if (process.env.JAZZ_WASM_BUILD_FAULT === "after-old-moved")
      process.kill(process.pid, "SIGKILL");
    renameSync(stagePath, packagePath);
    transaction.state = "new-published";
    writeJournal(journalPath(packageDir), transaction);
    if (!matches(packagePath, hashes, files))
      throw new Error("published package does not match staged hashes");
    if (existsSync(backupPath)) rmSync(backupPath, { recursive: true, force: true });
    rmSync(journalPath(packageDir), { force: true });
  } catch (error) {
    recoverWasmPackageTransaction(packageDir, files);
    throw new Error(`WASM package publish transaction failed: ${error.message}`);
  } finally {
    if (existsSync(stagePath)) rmSync(stagePath, { recursive: true, force: true });
    held.release?.();
  }
}
export function writeWasmStageManifest(stagePath, profile, kind = "wasm") {
  if (process.env.JAZZ_WASM_BUILD_FAULT === "manifest-write")
    throw new Error("planted staged manifest write failure");
  writeManifest(root, kind, profile, undefined, { wasmPackageDir: stagePath });
}
/**
 * Refuse a staged browser package that holds code its build leaves out: the
 * backend's exports in either build, and the encryption runtime in the plain
 * one. Release builds also drop symbol hashes and must not link the SQLite
 * extensions the browser build omits.
 */
export function sealWasmStage(stagePath, kind, profile) {
  const wasm = join(stagePath, `${wasmBuilds[kind].outName}_bg.wasm`);
  if (profile === "release") {
    stripSymbolHashesInFile(wasm);
    assertNoOmittedSqliteExtensions(readFileSync(wasm));
  }
  const module = readFileSync(wasm);
  assertNoBackendExports(module);
  if (kind === "wasm-plain") {
    assertNoEncryptionExports(module);
    // wasm-pack's `.gitignore` of `*` would keep the plain build out of the
    // jazz-wasm tarball (npm honours it there; `check:plain-pack`).
    rmSync(join(stagePath, ".gitignore"), { force: true });
  }
  writeWasmStageManifest(stagePath, profile, kind);
}
function atomicWrite(path, contents) {
  const temporary = `${path}.${process.pid}.${Date.now()}.${Math.random().toString(36).slice(2)}.tmp`;
  writeFileSync(temporary, contents, { mode: 0o600 });
  renameSync(temporary, path);
}
function realRegularFile(path, label) {
  if (!existsSync(path)) throw new Error(`NAPI generation is missing ${label}`);
  const stat = lstatSync(path);
  if (!stat.isFile() || stat.isSymbolicLink())
    throw new Error(`NAPI generation ${label} must be a real regular file`);
}
function assertRealNapiGeneration(path, expectedBinding, { sealed = true } = {}) {
  if (!existsSync(path) || !lstatSync(path).isDirectory() || lstatSync(path).isSymbolicLink())
    throw new Error("NAPI generation stage is not a real directory");
  const required = [
    [join(path, expectedBinding), expectedBinding],
    [join(path, "index.js"), "generated loader"],
    [join(path, "index.d.ts"), "generated declarations"],
  ];
  if (sealed) required.push([join(path, ".jazz-artifact-manifest.json"), "sealed manifest"]);
  for (const [candidate, label] of required) realRegularFile(candidate, label);
}
function displayArtifactPath(path) {
  return relative(root, path).replaceAll("\\\\", "/");
}
function declarationMismatchDiagnostic(stablePath, generatedPath, stable, generated) {
  const stableLines = stable.split("\n");
  const generatedLines = generated.split("\n");
  const firstDifference = stableLines.findIndex((line, index) => line !== generatedLines[index]);
  const line =
    firstDifference === -1 ? Math.min(stableLines.length, generatedLines.length) : firstDifference;
  const start = Math.max(0, line - 2);
  const end = Math.min(Math.max(stableLines.length, generatedLines.length), line + 3);
  const render = (lines, prefix) =>
    lines
      .slice(start, end)
      .map((value, index) => `${prefix}${String(start + index + 1).padStart(5)} | ${value}`)
      .join("\n");
  return [
    "NAPI build generated declarations that differ from the public package type surface; update the checked-in declaration before activating.",
    `checked-in declarations: ${displayArtifactPath(stablePath)}`,
    `generated declarations: ${displayArtifactPath(generatedPath)}`,
    `first difference near line ${line + 1}:`,
    "--- checked-in",
    render(stableLines, "-"),
    "+++ generated",
    render(generatedLines, "+"),
  ].join("\n");
}
export function publishExpectedFingerprint(
  kind,
  fingerprint,
  packageDir = join(root, "crates", "jazz-napi"),
) {
  // Producer tasks never mutate jazz-tools source; release assembly derives
  // those expectations from sealed downloaded manifests. NAPI's package-local
  // fallback, however, is generated output and is used when no worktree
  // generation pointer exists (for example in an installed platform package).
  // Keep it in step with the binary before that binary can become active.
  if (kind !== "napi") return;
  const path = join(packageDir, "native-artifact-fingerprint.cjs");
  atomicWrite(
    path,
    `// Generated by dev/artifacts/build.mjs.\nmodule.exports = {\n  expectedNativeArtifactFingerprint:\n    ${JSON.stringify(fingerprint)},\n};\n`,
  );
}
function napiGenerationPointer(packageDir, generationPath, fingerprint) {
  const loader = relative(packageDir, join(generationPath, "index.js")).replaceAll("\\", "/");
  if (loader.startsWith("../") || loader === "..")
    throw new Error("staged NAPI generation escaped its package directory");
  return `// Generated by dev/artifacts/build.mjs.\nconst nativeBinding = require(${JSON.stringify(`./${loader}`)});\nmodule.exports = { nativeBinding, expectedNativeArtifactFingerprint: ${JSON.stringify(fingerprint)} };\n`;
}
/** Publish a fully validated NAPI generation by atomically changing one loader pointer. */
export function publishNapiGeneration(
  stagePath,
  packageDir,
  fingerprint,
  { lease = undefined, afterPointerCommit = undefined } = {},
) {
  const held = lease ? { lease: verifyArtifactBuildLease(lease) } : acquireArtifactLease();
  let generationPath;
  let pointerCommitted = false;
  try {
    const bindings = readdirSync(stagePath, { withFileTypes: true })
      .map((entry) => entry.name)
      .filter((name) => name.endsWith(".node"));
    if (bindings.length !== 1)
      throw new Error("NAPI generation must contain exactly one target native binding");
    assertRealNapiGeneration(stagePath, bindings[0]);
    const generationRoot = join(packageDir, ".native-artifacts");
    mkdirSync(generationRoot, { recursive: true });
    generationPath = join(
      generationRoot,
      `generation-${process.pid}-${Date.now()}-${Math.random().toString(36).slice(2)}`,
    );
    renameSync(stagePath, generationPath);
    // The pointer is the sole reader-facing runtime switch. All generated JS,
    // d.ts, native bytes and stage manifest are already present in this directory.
    if (process.env.JAZZ_NAPI_BUILD_FAULT === "pointer-write")
      throw new Error("planted NAPI final-pointer failure");
    atomicWrite(
      join(packageDir, "native-binding.pointer.cjs"),
      napiGenerationPointer(packageDir, generationPath, fingerprint),
    );
    pointerCommitted = true;
    // A fallback marker is consulted only when no generated pointer exists.
    // Commit the pointer first so a SIGKILL can leave either the complete prior
    // state or a complete new pointer state, never a new fallback paired with
    // an old/missing pointer generation.
    if (process.env.JAZZ_NAPI_BUILD_FAULT === "after-pointer-write")
      process.kill(process.pid, "SIGKILL");
    afterPointerCommit?.();
    return generationPath;
  } catch (error) {
    if (!pointerCommitted && generationPath && existsSync(generationPath))
      rmSync(generationPath, { recursive: true, force: true });
    throw error;
  } finally {
    held.release?.();
  }
}
export function validateNapiStage(
  stagePath,
  expectedBinding,
  fingerprint,
  target,
  { stableDeclarationsPath = join(root, "crates/jazz-napi/index.d.ts") } = {},
) {
  const binding = join(stagePath, expectedBinding);
  const loader = join(stagePath, "index.js");
  const declarations = join(stagePath, "index.d.ts");
  assertRealNapiGeneration(stagePath, expectedBinding, { sealed: false });
  const generatedDeclarations = readFileSync(declarations, "utf8");
  const stableDeclarations = readFileSync(stableDeclarationsPath, "utf8");
  // napi-rs follows the host's native line endings. Declaration parity is a
  // semantic ABI guard, so Windows CRLF must compare equal to the checked-in
  // LF surface while every other generated difference remains fatal.
  const normalizeLineEndings = (value) => value.replaceAll("\r\n", "\n");
  const normalizedGeneratedDeclarations = normalizeLineEndings(generatedDeclarations);
  const normalizedStableDeclarations = normalizeLineEndings(stableDeclarations);
  if (normalizedGeneratedDeclarations !== normalizedStableDeclarations)
    throw new Error(
      declarationMismatchDiagnostic(
        stableDeclarationsPath,
        declarations,
        normalizedStableDeclarations,
        normalizedGeneratedDeclarations,
      ),
    );
  if (target !== hostTarget) return;
  const receipt = spawnSync(
    process.execPath,
    [
      "--input-type=module",
      "-e",
      `import { createRequire } from "node:module"; const require=createRequire(import.meta.url); const binding=require(process.argv[1]); const { validateNapiBindingRuntimeSurface }=await import(process.argv[2]); validateNapiBindingRuntimeSurface(binding, process.argv[3]);`,
      loader,
      import.meta.url,
      fingerprint,
    ],
    { stdio: "inherit" },
  );
  if ((receipt.status ?? 1) !== 0)
    throw new Error(
      "NAPI build produced an unloadable or incompatible staged host generation; refusing to publish",
    );
}

/// Add package-wrapper APIs which deliberately do not exist in the raw native
/// declaration surface. The raw `__closePollable` ABI is hidden from generated
/// TypeScript; `index.cjs` owns it and exposes this Promise contract instead.
export function applyNapiPackageDeclarationOverlay(stagePath) {
  const declarationsPath = join(stagePath, "index.d.ts");
  const declarations = readFileSync(declarationsPath, "utf8");
  const lines = declarations.split("\n");
  const classStart = lines.indexOf("export declare class NapiDb {");
  if (classStart === -1) throw new Error("generated NAPI declarations are missing NapiDb");
  const classEnd = lines.findIndex((line, index) => index > classStart && line === "}");
  if (classEnd === -1) throw new Error("generated NAPI declarations have an unterminated NapiDb");
  if (lines.slice(classStart, classEnd).some((line) => /\bclose\s*\(/.test(line)))
    throw new Error("raw NAPI declarations unexpectedly expose close; wrapper overlay refused");
  lines.splice(classEnd, 0, "  close(): Promise<undefined>");
  writeFileSync(declarationsPath, lines.join("\n"));
}

/**
 * Runtime methods used by jazz-tools before a staged NAPI generation can
 * become the active package binding. Keep this separate from declaration
 * parity: generated type declarations can name a method that the binary does
 * not actually export.
 */
export function validateNapiBindingRuntimeSurface(binding, expectedFingerprint) {
  if (
    !binding ||
    typeof binding.nativeArtifactFingerprint !== "function" ||
    binding.nativeArtifactFingerprint() !== expectedFingerprint ||
    typeof binding.NapiDb !== "function" ||
    typeof binding.NapiDb.prototype.tick !== "function" ||
    typeof binding.NapiDb.prototype.wireFeatures !== "function"
  )
    throw new Error(
      "NAPI build is missing a required runtime surface (nativeArtifactFingerprint, NapiDb.tick, or NapiDb.wireFeatures)",
    );
}
/**
 * wasm-pack is not a Cargo or pnpm dependency, so a fresh checkout may lack it.
 * Fail before staging with an install hint instead of a bare spawn ENOENT.
 */
// process.report names the runtime glibc version only on glibc hosts.
const isGlibc = () => Boolean(process.report?.getReport?.().header?.glibcVersionRuntime);
export function requireWasmPack(env = process.env, { run = spawnSync } = {}) {
  const probe = run("wasm-pack", ["--version"], {
    cwd: root,
    env,
    encoding: "utf8",
    shell: process.platform === "win32",
    timeout: 30_000,
  });
  if (probe.error || probe.status !== 0)
    throw new Error(
      "WASM builds need wasm-pack on PATH, and it was not found. " +
        "Run `pnpm run ensure:rust-toolchain` from the repository root " +
        "(or `cargo install wasm-pack@0.13.1 --locked`), then rerun the build.",
    );
}
/** Put `dir` first on `env`'s PATH (spelled `Path` on Windows). */
export function prependPath(env, dir) {
  const name = Object.keys(env).find((key) => key.toUpperCase() === "PATH") ?? "PATH";
  env[name] = env[name] ? `${dir}${delimiter}${env[name]}` : dir;
}
export function buildArtifact(kind, profile = "release", extraArgs = []) {
  const selected = commands[kind]?.[profile];
  if (!selected)
    throw new Error(
      "usage: build.mjs <wasm fast|release|profiling | wasm-plain fast|release|profiling | napi debug|release>",
    );
  const isWasm = kind in wasmBuilds;
  if (kind !== "napi" && extraArgs.length)
    throw new Error("only napi builds accept extra napi CLI arguments");
  const [command, selectedArgs, cargoArgs = []] = selected;
  const targetIndex = extraArgs.indexOf("--target");
  const target = targetIndex === -1 ? undefined : extraArgs[targetIndex + 1];
  const resolvedNapiTarget = target ?? hostTarget;
  const expectedNapiBinding = kind === "napi" && napiBindingForTarget[resolvedNapiTarget];
  if (kind === "napi" && !expectedNapiBinding)
    throw new Error(`unsupported NAPI target ${resolvedNapiTarget ?? "unknown"}`);
  if (kind === "napi" && !target && process.platform === "linux" && !isGlibc())
    throw new Error(
      "local NAPI builds support glibc Linux only (the binding is linux-*-gnu); this host looks " +
        "like musl (e.g. Alpine). Build on a glibc distribution or pass an explicit --target.",
    );
  // Resolve prerequisites before taking the lease or staging any output.
  const buildEnv = isWasm ? wasmBuildEnvironment() : process.env;
  if (command === "wasm-pack") requireWasmPack(buildEnv);
  // wasm-pack runs the first wasm-opt on PATH, and otherwise downloads its own
  // version. Its dev profile (`fast`) runs none.
  if (isWasm && profile !== "fast") prependPath(buildEnv, wasmOptBinDir());
  // No reader-facing generated file is touched before holding the clone-wide
  // lease. The fingerprint is pure source/tool metadata at this point.
  const artifactLock = acquireArtifactLease();
  const fingerprint =
    kind === "napi"
      ? nativeArtifactFingerprint(root, kind, profile, resolvedNapiTarget)
      : nativeArtifactFingerprint(root, kind, profile);
  const wasmStage = isWasm ? createWasmPackageStage(root, profile, kind) : undefined;
  const napiStage =
    kind === "napi" ? mkdtempSync(join(root, "crates", "jazz-napi", ".napi-stage-")) : undefined;
  const napiPath = expectedNapiBinding && join(napiStage, expectedNapiBinding);
  let cache;
  let restored = false;
  let captured;
  let published = false;
  const args = [
    ...selectedArgs,
    ...(artifactExtraFeatures(kind).length > 0
      ? ["--features", artifactExtraFeatures(kind).join(",")]
      : []),
    ...extraArgs,
    ...(wasmStage ? ["--out-dir", wasmStage.outDir] : []),
    ...(napiStage ? ["--output-dir", napiStage] : []),
    // wasm-pack forwards everything after `--` to cargo, so this goes last.
    ...(cargoArgs.length ? ["--", ...cargoArgs] : []),
  ];
  try {
    if (kind === "napi" && process.env.JAZZ_NAPI_BUILD_FAULT === "producer")
      throw new Error("planted NAPI producer failure before staging");
    // Under the correctness producer, raw compiler output for these exact
    // inputs, tools and arguments may already exist (native-build-cache.mjs).
    // A restored entry fills the same fresh stage and goes through every
    // check below exactly as a build's output does.
    const stagePath = wasmStage?.path ?? napiStage;
    cache = nativeBuildCache(root, {
      kind,
      profile,
      target: kind === "napi" ? resolvedNapiTarget : undefined,
      // Stage paths are fresh temporary names, not inputs.
      args: [command, ...args.filter((arg) => arg !== wasmStage?.outDir && arg !== napiStage)],
    });
    restored = Boolean(cache?.restore(stagePath));
    if (!restored) {
      const result = spawnSync(command, args, {
        cwd: root,
        stdio: "inherit",
        shell: process.platform === "win32",
        env: { ...buildEnv, JAZZ_NATIVE_ARTIFACT_FINGERPRINT: fingerprint },
      });
      if (result.error) throw result.error;
      if (result.status !== 0) {
        if (wasmStage)
          throw new Error(
            `WASM ${profile} build failed before publishing staged package ${basename(wasmStage.path)}; the prior package remains intact`,
          );
        process.exitCode = result.status ?? 1;
        return;
      }
      captured = cache?.capture(stagePath);
    }
    if (wasmStage) {
      sealWasmStage(wasmStage.path, kind, profile);
      publishWasmPackage(
        wasmStage.path,
        join(root, "crates", "jazz-wasm", wasmBuilds[kind].packageDir),
        {
          profile,
          lease: artifactLock.lease,
          files: wasmPackageFilesFor(kind),
        },
      );
      publishExpectedFingerprint(kind, fingerprint);
      const problem = verifyManifest(root, kind, profile);
      if (problem) throw new Error(`published WASM manifest verification failed: ${problem}`);
      published = true;
    } else {
      if (process.env.JAZZ_NAPI_BUILD_FAULT === "missing") rmSync(napiPath, { force: true });
      if (process.env.JAZZ_NAPI_BUILD_FAULT === "unloadable")
        writeFileSync(napiPath, "not a native module");
      applyNapiPackageDeclarationOverlay(napiStage);
      validateNapiStage(napiStage, expectedNapiBinding, fingerprint, resolvedNapiTarget);
      // Seal a manifest inside the generation before it can become active.
      if (process.env.JAZZ_NAPI_BUILD_FAULT === "manifest-write")
        throw new Error("planted NAPI staged manifest write failure");
      writeManifest(root, kind, profile, target, {
        napiBindings: [napiPath],
        napiManifestDir: napiStage,
      });
      if (process.env.JAZZ_NAPI_BUILD_FAULT === "switch-boundary")
        throw new Error("planted NAPI publication-boundary failure");
      publishNapiGeneration(napiStage, join(root, "crates", "jazz-napi"), fingerprint, {
        lease: artifactLock.lease,
        afterPointerCommit: () => publishExpectedFingerprint(kind, fingerprint),
      });
      published = true;
    }
  } finally {
    // Only output that passed every check above becomes (or stays) an entry.
    if (published) captured?.commit();
    else {
      captured?.discard();
      if (restored) cache.evict();
    }
    if (wasmStage && existsSync(wasmStage.path))
      rmSync(wasmStage.path, { recursive: true, force: true });
    if (napiStage && existsSync(napiStage)) rmSync(napiStage, { recursive: true, force: true });
    artifactLock.release?.();
  }
}
if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const [kind, profile = "release", ...extraArgs] = process.argv.slice(2);
  try {
    buildArtifact(kind, profile, extraArgs);
  } catch (error) {
    console.error(`artifact build: ${error.message}`);
    process.exitCode = 1;
  }
}
