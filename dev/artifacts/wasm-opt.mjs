// The one wasm-opt (binaryen) every release build of jazz-wasm runs: the
// browser builds (build.mjs, which puts it first on wasm-pack's PATH), and the
// Durable Object and backend builds (crates/jazz-wasm/size-build.mjs). Another
// version optimises differently, so no other wasm-opt is ever used.
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, renameSync, rmSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

// 123 or later: before that, the Linux release binary's allocator made
// threads wait on each other, and this step took minutes instead of seconds
// (https://github.com/WebAssembly/binaryen/pull/7378).
// EXPERIMENT ONLY: JAZZ_EXPERIMENT_BINARYEN=117 builds the control.
const old = process.env.JAZZ_EXPERIMENT_BINARYEN === "117";
export const BINARYEN = old ? "version_117" : "version_130";
/** What `wasm-opt --version` prints. */
export const WASM_OPT_VERSION = `wasm-opt version ${old ? 117 : 130} (${BINARYEN})`;

/** binaryen's release archives of BINARYEN, by `${process.platform}-${process.arch}`, with their SHA-256. */
export const RELEASES = {
  "linux-x64": ["x86_64-linux", old ? "3dc677006555b355ea2da5e82602065a161d5e83eaefd3f759afa00b96e83212" : "0a18362361ad05465118cd8eeb72edaeec89de6894bc283576ef4e07aa3babcc"],
  "linux-arm64": [
    "aarch64-linux",
    "e6ae6e09ac40f4e14bc5be6f687c58e2995c84170013975fa641809dd3b480a0",
  ],
  "darwin-x64": [
    "x86_64-macos",
    "d3e2d1235b70c93c54b52eabc1625ea960965152218754f1f4eeb0f873c48e03",
  ],
  "darwin-arm64": [
    "arm64-macos",
    "79d3ab9f417d9e215f15f598f523d001a7d9ac1e59367e5c869fbdabd1cba72e",
  ],
  "win32-x64": [
    "x86_64-windows",
    "cc09c874f4332d00aa32ab72745a9b98c9a172f795762f21d03e70638a3f7f4c",
  ],
};

function versionOf(bin) {
  try {
    return execFileSync(bin, ["--version"], { encoding: "utf8" }).trim();
  } catch {
    return undefined;
  }
}

function download(url, file) {
  execFileSync("curl", ["-sSfL", "--retry", "3", "-o", file, url], { stdio: "inherit" });
}

/**
 * The directory holding the pinned wasm-opt: binaryen's own release archive,
 * downloaded once into ~/.cache/jazz and checked against its SHA-256.
 */
export function wasmOptBinDir({
  cacheDir = join(homedir(), ".cache/jazz"),
  platform = `${process.platform}-${process.arch}`,
  fetchArchive = download,
} = {}) {
  const release = RELEASES[platform];
  if (!release)
    throw new Error(
      `WASM release builds need ${WASM_OPT_VERSION}, and binaryen has no pinned release for ${platform}`,
    );
  const [name, sha256] = release;
  const installed = join(cacheDir, `binaryen-${BINARYEN}-${name}`);
  const executable = platform.startsWith("win32") ? "wasm-opt.exe" : "wasm-opt";
  if (versionOf(join(installed, "bin", executable)) === WASM_OPT_VERSION)
    return join(installed, "bin");

  const archive = `binaryen-${BINARYEN}-${name}.tar.gz`;
  const url = `https://github.com/WebAssembly/binaryen/releases/download/${BINARYEN}/${archive}`;
  console.log(`wasm-opt: downloading ${url}`);
  mkdirSync(cacheDir, { recursive: true });
  // Unpacked beside its destination and renamed into place, so a build running
  // at the same time never sees half of it.
  const stage = mkdtempSync(join(cacheDir, ".binaryen-"));
  try {
    const file = join(stage, archive);
    fetchArchive(url, file);
    const actual = createHash("sha256").update(readFileSync(file)).digest("hex");
    if (actual !== sha256) throw new Error(`${archive} has SHA-256 ${actual}, expected ${sha256}`);
    execFileSync("tar", ["-xzf", archive], { cwd: stage, stdio: "inherit" });
    const unpacked = join(stage, `binaryen-${BINARYEN}`);
    const version = versionOf(join(unpacked, "bin", executable));
    if (version !== WASM_OPT_VERSION)
      throw new Error(`the downloaded wasm-opt reports ${version ?? "nothing"}`);
    try {
      rmSync(installed, { recursive: true, force: true });
      renameSync(unpacked, installed);
    } catch (error) {
      // Another build installed it first.
      if (versionOf(join(installed, "bin", executable)) !== WASM_OPT_VERSION) throw error;
    }
  } finally {
    rmSync(stage, { recursive: true, force: true });
  }
  return join(installed, "bin");
}

/** The pinned wasm-opt executable. */
export function wasmOpt() {
  return join(wasmOptBinDir(), process.platform === "win32" ? "wasm-opt.exe" : "wasm-opt");
}

// `node dev/artifacts/wasm-opt.mjs` prints its path, for shell scripts.
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  console.log = console.error;
  process.stdout.write(`${wasmOpt()}\n`);
}
