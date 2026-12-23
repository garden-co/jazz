#!/usr/bin/env node
// Production builds the release checks make and no other merge-group job does,
// so a dependency upgrade that breaks them shows before merge:
//   - `next build` of every Next.js example that Examples E2E builds;
//   - the Expo bundle of the React Native device acceptance app.
//
//   node dev/gates/example-builds.mjs
//
// Each Next.js example is copied out with the packages this checkout built and
// the dependency versions in pnpm-lock.yaml, from pnpm's store: nothing is
// downloaded and no install script runs. (Examples E2E installs fresh from
// npm instead, as a new user would.) All builds run even if one fails.
import { spawn } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { isDeepStrictEqual } from "node:util";
import { parse, stringify } from "yaml";
import { patchInstalledJazzNapi, variantEnv } from "../examples-e2e/run.mjs";
import { VARIANTS } from "../examples-e2e/variants.mjs";

const root = resolve(fileURLToPath(new URL("../..", import.meta.url)));
/** Next.js builds at once; each keeps several cores busy. */
const NEXT_BUILDS_AT_ONCE = 5;

/** The example variants built with Next.js. */
export function nextVariants() {
  return VARIANTS.filter(({ dir }) => {
    const manifest = JSON.parse(readFileSync(join(root, dir, "package.json"), "utf8"));
    return Boolean(manifest.dependencies?.next);
  });
}

/**
 * The variables of this process a build gets. In a merge group the job holds
 * credentials that can write caches later builds trust, and tokens that can
 * request more; package code running here needs none, so only these pass.
 */
const BUILD_VARIABLES = ["PATH", "HOME", "TMPDIR", "LANG", "CI", "PNPM_HOME", "XDG_DATA_HOME"];

export function buildEnv(env = process.env) {
  return Object.fromEntries(
    BUILD_VARIABLES.filter((name) => env[name] !== undefined).map((name) => [name, env[name]]),
  );
}

/** Runs pnpm, by default with only `buildEnv()`; returns whether it succeeded and what it printed. */
export function pnpm(args, { cwd, env = buildEnv() }) {
  const output = [];
  return new Promise((done) => {
    const finish = (ok) => done({ ok, output: Buffer.concat(output).toString("utf8") });
    const child = spawn("pnpm", args, { cwd, env, stdio: ["ignore", "pipe", "pipe"] });
    for (const stream of [child.stdout, child.stderr]) stream.on("data", (d) => output.push(d));
    child.on("error", (error) => {
      output.push(Buffer.from(String(error)));
      finish(false);
    });
    child.on("close", (code) => finish(code === 0));
  });
}

/** Prints a build's result, with the end of its output if it failed; returns the failed names. */
function report(name, started, { ok, output }) {
  console.log(`${ok ? "✔" : "✘"} ${name} ${((Date.now() - started) / 1000).toFixed(1)}s`);
  if (!ok) console.log(output.split("\n").slice(-80).join("\n"));
  return ok ? [] : [name];
}

/** The lockfile and manifest `pnpm deploy` wrote, as a plain install in the copy accepts them. */
export function standalone(lockfile, manifest, packageManager) {
  const lock = parse(lockfile);
  // The copy's manifest names versions, not catalogs.
  delete lock.catalogs;
  const app = JSON.parse(manifest);
  app.packageManager = packageManager;
  // No dependency may run an install script. This stands in for
  // --ignore-scripts, with which pnpm looks for GitHub-hosted packages in a
  // store entry that the workspace's own install doesn't make.
  app.pnpm = { ...app.pnpm, onlyBuiltDependencies: [] };
  return { lockfile: stringify(lock), manifest: `${JSON.stringify(app, null, 2)}\n` };
}

/** The registry packages of `copied` that `root` doesn't lock with the same content. */
export function unlockedPackages(copied, root) {
  return Object.entries(copied.packages ?? {})
    .filter(([key, { resolution }]) => {
      // The workspace's own packages, copied from this checkout.
      if (resolution?.type === "directory") return false;
      return !isDeepStrictEqual(resolution, root.packages[key]?.resolution);
    })
    .map(([key]) => key);
}

/** Copies the example in `dir` to `appDir` and installs it there, as the header says. */
async function installCopy(dir, appDir, rootLock) {
  // Next.js leaves a native addon alone only inside node_modules, where the
  // workspace has a link, so the example can't build in place.
  // `pnpm deploy` writes the copy and its lockfile, then refuses its own
  // install because the workspace doesn't set injectWorkspacePackages. So its
  // result says nothing; the frozen install below fails if a file is missing.
  const deployed = await pnpm(
    [
      ...["--filter", `./${dir}`, "--config.inject-workspace-packages=true"],
      ...["deploy", "--offline", "--ignore-scripts", appDir],
    ],
    { cwd: root },
  );
  const lockPath = join(appDir, "pnpm-lock.yaml");
  const manifestPath = join(appDir, "package.json");
  if (!statSync(lockPath, { throwIfNoEntry: false })) return { ok: false, output: deployed.output };
  const { packageManager } = JSON.parse(readFileSync(join(root, "package.json"), "utf8"));
  const files = standalone(
    readFileSync(lockPath, "utf8"),
    readFileSync(manifestPath, "utf8"),
    packageManager,
  );
  const unlocked = unlockedPackages(parse(files.lockfile), rootLock);
  if (unlocked.length)
    return { ok: false, output: `not locked in pnpm-lock.yaml: ${unlocked.join(", ")}` };
  writeFileSync(lockPath, files.lockfile);
  writeFileSync(manifestPath, files.manifest);
  const installed = await pnpm(["install", "--frozen-lockfile", "--offline"], { cwd: appDir });
  if (!installed.ok) return installed;
  patchInstalledJazzNapi(appDir);
  return installed;
}

async function buildNextExamples(workDir) {
  const queue = nextVariants();
  const rootLock = parse(readFileSync(join(root, "pnpm-lock.yaml"), "utf8"));
  const failed = [];
  const worker = async () => {
    for (let variant = queue.shift(); variant; variant = queue.shift()) {
      const started = Date.now();
      const appDir = join(workDir, variant.name);
      // Report what one example throws like a failed build, so the rest still run.
      let result = await installCopy(variant.dir, appDir, rootLock).catch((error) => ({
        ok: false,
        output: String(error?.stack ?? error),
      }));
      const installed = ((Date.now() - started) / 1000).toFixed(1);
      if (result.ok) {
        const env = variantEnv(variant, {
          dataPath: join(workDir, `${variant.name}-data`),
          baseEnv: buildEnv(),
        });
        result = await pnpm(["build"], { cwd: appDir, env });
      }
      failed.push(...report(`next build ${variant.name} (install ${installed}s)`, started, result));
    }
  };
  await Promise.all(Array.from({ length: NEXT_BUILDS_AT_ONCE }, worker));
  return failed;
}

/** `expo export:embed` as the app's native Android build runs it. */
async function bundleExpoApp(workDir) {
  const cwd = join(root, "dev", "rn-device-acceptance");
  const bundle = join(workDir, "expo.js");
  const args = ["exec", "expo", "export:embed", "--platform", "android", "--dev", "false"];
  args.push("--entry-file", join(cwd, "index.js"), "--bundle-output", bundle);
  args.push("--assets-dest", join(workDir, "expo-assets"), "--reset-cache");
  const started = Date.now();
  const { ok, output } = await pnpm(args, { cwd });
  const written = (statSync(bundle, { throwIfNoEntry: false })?.size ?? 0) > 0;
  return report("Expo bundle rn-device-acceptance", started, { ok: ok && written, output });
}

async function main() {
  // `pnpm pack` runs this script, which puts the native loader and binary this
  // checkout built into the package; `pnpm deploy` doesn't.
  const staged = await pnpm(["run", "prepack"], { cwd: join(root, "crates", "jazz-napi") });
  if (!staged.ok) {
    console.log(`jazz-napi has no release build to use\n${staged.output}`);
    process.exitCode = 1;
    return;
  }
  // Beside the checkout, not in the system's temporary directory: pnpm keeps a
  // store per disk, and only the checkout's has the packages.
  const workDir = mkdtempSync(join(dirname(root), "example-builds-"));
  try {
    const failed = (await Promise.all([buildNextExamples(workDir), bundleExpoApp(workDir)])).flat();
    if (failed.length) {
      console.log(`\nFailed: ${failed.join(", ")}`);
      process.exitCode = 1;
    }
  } finally {
    rmSync(workDir, { recursive: true, force: true });
  }
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) await main();
