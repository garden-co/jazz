// Bundle the vercel() handover driver (src/backend/vercel-handover-driver-main.ts)
// with `@vercel/sandbox` into one CommonJS script for the Sandbox's Node, and
// publish it as dist/backend/vercel-handover-driver-bundle.js, which exports
// it as a string: a function writes it into the core's Sandbox when it
// triggers a handover (see vercel-handover-driver.ts). The source module of
// that name exports `undefined`; only a build has the driver.
//
// `@vercel/sandbox` is pinned: the bundle is what runs in every Sandbox, so
// it is exactly the version tested here, whatever an app installs. 4.1 and
// later don't load in plain Node (jazz#6368); a new pin needs the handover's
// sandbox test to pass with it.
import { build } from "esbuild";
import { createHash } from "node:crypto";
import { mkdir, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

export const DRIVER_SANDBOX_SDK_VERSION = "3.9.1";

const packageRoot = fileURLToPath(new URL("..", import.meta.url));
const entry = resolve(packageRoot, "src/backend/vercel-handover-driver-main.ts");
const outFile = resolve(packageRoot, "dist/backend/vercel-handover-driver-bundle.js");

/**
 * Each npm package among the bundle's inputs, once, with its LICENSE and
 * NOTICE files (or the licence its package.json names, when it ships no
 * file); throws for a package with neither.
 */
async function bundledLicenses(inputs) {
  const packages = new Map();
  for (const input of inputs) {
    const match = /^(.*node_modules\/(?:@[^/]+\/)?[^/]+)\//.exec(input);
    if (match) packages.set(match[1], undefined);
  }
  const sections = [];
  for (const dir of [...packages.keys()].sort()) {
    const absolute = resolve(packageRoot, dir);
    const pkg = JSON.parse(await readFile(join(absolute, "package.json"), "utf8"));
    const files = (await readdir(absolute)).filter((f) => /^(licen[cs]e|notice)/i.test(f)).sort();
    const texts = await Promise.all(files.map((f) => readFile(join(absolute, f), "utf8")));
    if (texts.length === 0 && !pkg.license) {
      throw new Error(`${pkg.name}, bundled into the handover driver, names no licence`);
    }
    sections.push(
      `${pkg.name}@${pkg.version} (${pkg.license ?? "see below"})\n\n${texts.join("\n\n") || `Licensed under ${pkg.license}.`}`,
    );
  }
  return sections.join("\n\n---\n\n");
}

/** The bundled driver: its source, and the file name it goes by in a Sandbox. */
export async function bundleHandoverDriver() {
  const require = createRequire(entry);
  const sdkPackage = resolve(dirname(require.resolve("@vercel/sandbox")), "..", "package.json");
  const { version } = JSON.parse(await readFile(sdkPackage, "utf8"));
  if (version !== DRIVER_SANDBOX_SDK_VERSION) {
    throw new Error(
      `the handover driver bundles @vercel/sandbox ${DRIVER_SANDBOX_SDK_VERSION}, but ${version} is installed; install the pinned version (or move the pin, see this script)`,
    );
  }
  const result = await build({
    // The program: `main`, exiting with its code; a crash is logged, and a
    // trigger starts the driver again, which resumes from its state.
    stdin: {
      contents: `import { main } from ${JSON.stringify(entry)};
import { describeError } from ${JSON.stringify(resolve(dirname(entry), "vercel-handover.ts"))};
main(process.argv.slice(2)).then(
  (code) => process.exit(code),
  (error) => {
    console.error(new Date().toISOString() + " jazz handover-driver: crashed (a trigger starts it again, and it resumes from its state): " + describeError(error) + "\\n" + (error?.stack ?? ""));
    process.exit(1);
  },
);
`,
      resolveDir: dirname(entry),
      sourcefile: "handover-driver-entry.ts",
      loader: "ts",
    },
    bundle: true,
    platform: "node",
    format: "cjs",
    target: "node22",
    minify: true,
    keepNames: true,
    write: false,
    legalComments: "none",
    metafile: true,
    define: { JAZZ_DRIVER_SDK_VERSION: JSON.stringify(version) },
    logLevel: "silent",
  });
  if (result.warnings.length) {
    throw new Error(
      `bundling the handover driver warned: ${result.warnings.map((w) => w.text).join("; ")}`,
    );
  }
  // The licences of every package the bundle includes, appended to it:
  // they ship with jazz-tools, inside this script (Apache-2.0 and MIT both
  // ask for their text to go along).
  const notices = await bundledLicenses(Object.keys(result.metafile.inputs));
  const source = `${result.outputFiles[0].text}\n/*! Bundled third-party code and its licences:\n\n${notices.replaceAll("*/", "* /")}\n*/\n`;
  const id = `driver-${createHash("sha256").update(source).digest("hex").slice(0, 16)}.js`;
  return { source, id, sdkVersion: version };
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? "").href) {
  const { source, id } = await bundleHandoverDriver();
  await mkdir(dirname(outFile), { recursive: true });
  await writeFile(
    outFile,
    `// Generated by scripts/bundle-handover-driver.mjs: the vercel() handover driver.\n` +
      `export const HANDOVER_DRIVER = ${JSON.stringify(source)};\n` +
      `export const HANDOVER_DRIVER_ID = ${JSON.stringify(id)};\n`,
  );
  // tsrs's map is of the source module's placeholder, not of this file.
  await rm(`${outFile}.map`, { force: true });
  console.log(`bundled the handover driver: ${id}, ${Math.round(source.length / 1024)} KiB`);
}
