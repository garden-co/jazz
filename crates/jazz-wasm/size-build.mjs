// The size-tuned WASM builds a Cloudflare Worker hosts: the Durable Object
// core (`durable-object/build.mjs`) and the workerd backend
// (`backend/build.mjs`). A Worker's compressed size is capped (3 MB on the
// Workers Free plan), so these builds trade some speed for size, unlike the
// speed-tuned browser and Node builds:
// - Rust: opt-level "z", fat LTO, one codegen unit, panic = abort;
// - wasm-opt -Oz, without the name section (wasm-pack's own wasm-opt step is
//   skipped: its flags are the browser build's).
import { execFileSync } from "node:child_process";
import { rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { WASM_OPT_VERSION, wasmOpt } from "../../dev/artifacts/wasm-opt.mjs";

/** The jazz-wasm crate. */
export const root = fileURLToPath(new URL(".", import.meta.url));
const env = {
  ...process.env,
  CARGO_PROFILE_RELEASE_OPT_LEVEL: "z",
  CARGO_PROFILE_RELEASE_LTO: "fat",
  CARGO_PROFILE_RELEASE_CODEGEN_UNITS: "1",
  CARGO_PROFILE_RELEASE_PANIC: "abort",
};
const run = (cmd, args) => execFileSync(cmd, args, { cwd: root, env, stdio: "inherit" });

/**
 * `--wasm-opt-level O1` swaps only the final wasm-opt level, for merge-group
 * CI's Durable Object tests: -Oz is two serial whole-module passes and ~3.5
 * minutes there with binaryen 117 (-O1: ~16 s). Same Rust, same fat LTO. Everything that ships
 * or gates a release is the default -Oz build: build-jazz-packages.yml and
 * nightly run the full Durable Object suite on it. The level is recorded in
 * pkg/build.json (not in the npm tarball), which the release smoke test
 * checks.
 */
const WASM_OPT_LEVELS = ["Oz", "O1"];

/** The wasm-opt level the command line asks for (`[--wasm-opt-level LEVEL]`), or exit with usage. */
export function wasmOptLevelFromArgs(argv = process.argv) {
  const levelFlag = argv.indexOf("--wasm-opt-level");
  const wasmOptLevel = levelFlag === -1 ? "Oz" : argv[levelFlag + 1];
  if (!WASM_OPT_LEVELS.includes(wasmOptLevel) || argv.length !== (levelFlag === -1 ? 2 : 4)) {
    console.error(`usage: build.mjs [--wasm-opt-level ${WASM_OPT_LEVELS.join("|")}]`);
    process.exit(2);
  }
  return wasmOptLevel;
}

/**
 * Build `outName` (`${outName}.js`, `${outName}_bg.wasm`) into `outDir` with
 * cargo `features` (with the crate's default features unless
 * `noDefaultFeatures`), size-tuned, at `wasmOptLevel`. `patchGlue(glue)` runs
 * on the generated JS after wasm-opt.
 */
export function sizeTunedBuild({
  label,
  features,
  noDefaultFeatures = false,
  outDir,
  outName,
  wasmOptLevel,
  patchGlue,
}) {
  run("wasm-pack", [
    "build",
    ".",
    "--target",
    "web",
    "--release",
    "--no-opt",
    "--out-dir",
    outDir,
    "--out-name",
    outName,
    "--no-pack",
    "--",
    ...(noDefaultFeatures ? ["--no-default-features"] : []),
    "--features",
    features,
  ]);
  const wasm = join(outDir, `${outName}_bg.wasm`);
  const bin = wasmOpt();
  console.log(`${label}: ${bin} (${WASM_OPT_VERSION})`);
  run(bin, [
    `-${wasmOptLevel}`,
    "--strip-debug",
    "--strip-producers",
    "--low-memory-unused",
    "--all-features",
    // Keep this: with every feature allowed, binaryen 123+ turns calls into
    // tail calls, which these builds never used and older Workers runtimes
    // may not load. Leaving them out costs about 1 KB.
    "--disable-tail-call",
    wasm,
    "-o",
    wasm,
  ]);
  patchGlue?.(join(outDir, `${outName}.js`));
  // wasm-pack's `.gitignore` of `*` would keep the build out of the tarball.
  rmSync(join(outDir, ".gitignore"), { force: true });
  writeFileSync(join(outDir, "build.json"), `${JSON.stringify({ wasmOptLevel })}\n`);
}

/** Fetch wasm-opt if it is missing, before builds that would each fetch it start together. */
export const prepareWasmOpt = () => void wasmOpt("prepare wasm-opt");
