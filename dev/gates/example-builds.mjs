#!/usr/bin/env node
// Production builds that otherwise only the release checks make, so that a
// dependency upgrade that breaks them shows before a release. The nightly
// tests run them on main; before merging such an upgrade, start
// .github/workflows/nightly-tests.yml by hand on its branch.
//   - `next build` of every Next.js example, copied out of the workspace and
//     installed from packed packages, as Examples E2E does (without its
//     browser tests);
//   - the Expo bundle of the React Native device acceptance app.
//
//   node dev/gates/example-builds.mjs [--tarball-dir <dir>]
//
// It packs the packages this checkout built, unless given a directory of
// tarballs. All builds run even if one fails.
import { spawn } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, statSync } from "node:fs";
import { availableParallelism, tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { packTarballs, runVariant } from "../examples-e2e/run.mjs";
import { VARIANTS } from "../examples-e2e/variants.mjs";

const root = resolve(fileURLToPath(new URL("../..", import.meta.url)));
/** Next.js builds at once; each keeps several cores busy. */
const NEXT_BUILDS_AT_ONCE = Math.max(2, Math.floor(availableParallelism() / 3));

/** The example variants built with Next.js. */
export function nextVariants() {
  return VARIANTS.filter(({ dir }) => {
    const manifest = JSON.parse(readFileSync(join(root, dir, "package.json"), "utf8"));
    return Boolean(manifest.dependencies?.next);
  });
}

async function buildNextExamples(tarballDir) {
  const queue = nextVariants();
  const failed = [];
  const worker = async () => {
    for (let variant = queue.shift(); variant; variant = queue.shift()) {
      const result = await runVariant(variant, { tarballDir, skipE2E: true });
      const timing = result.phases.map((p) => `${p.name}=${(p.ms / 1000).toFixed(1)}s`).join(" ");
      console.log(`${result.ok ? "✔" : "✘"} next build ${variant.name} ${timing}`);
      if (result.ok) continue;
      console.log(String(result.error?.message ?? result.error));
      failed.push(`next build ${variant.name}`);
    }
  };
  await Promise.all(Array.from({ length: NEXT_BUILDS_AT_ONCE }, worker));
  return failed;
}

/** `expo export:embed` as the app's native Android build runs it. */
async function bundleExpoApp(workDir) {
  const name = "Expo bundle rn-device-acceptance";
  const app = join(root, "dev", "rn-device-acceptance");
  const bundle = join(workDir, "expo.js");
  const started = Date.now();
  const args = ["exec", "expo", "export:embed", "--platform", "android", "--dev", "false"];
  args.push("--entry-file", join(app, "index.js"), "--bundle-output", bundle);
  args.push("--assets-dest", join(workDir, "expo-assets"), "--reset-cache");
  const output = [];
  const code = await new Promise((done) => {
    const child = spawn("pnpm", args, { cwd: app, stdio: ["ignore", "pipe", "pipe"] });
    for (const stream of [child.stdout, child.stderr]) stream.on("data", (d) => output.push(d));
    child.on("error", (error) => {
      output.push(Buffer.from(String(error)));
      done(1);
    });
    child.on("close", done);
  });
  const ok = code === 0 && (statSync(bundle, { throwIfNoEntry: false })?.size ?? 0) > 0;
  console.log(`${ok ? "✔" : "✘"} ${name} ${((Date.now() - started) / 1000).toFixed(1)}s`);
  if (!ok) console.log(Buffer.concat(output).toString("utf8").split("\n").slice(-80).join("\n"));
  return ok ? [] : [name];
}

async function main(argv) {
  if (!(argv.length === 0 || (argv.length === 2 && argv[0] === "--tarball-dir"))) {
    console.error("usage: example-builds.mjs [--tarball-dir <dir>]");
    process.exit(2);
  }
  const workDir = mkdtempSync(join(tmpdir(), "example-builds-"));
  try {
    const tarballDir = argv[1] ? resolve(argv[1]) : join(workDir, "tarballs");
    if (!argv[1]) await packTarballs(tarballDir, false);
    const failed = (
      await Promise.all([buildNextExamples(tarballDir), bundleExpoApp(workDir)])
    ).flat();
    if (failed.length) {
      console.log(`\nFailed: ${failed.join(", ")}`);
      process.exitCode = 1;
    }
  } finally {
    rmSync(workDir, { recursive: true, force: true });
  }
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url))
  await main(process.argv.slice(2));
