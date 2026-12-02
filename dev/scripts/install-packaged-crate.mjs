#!/usr/bin/env node
// Installs a binary crate the way its users do, `cargo install --locked
// <crate>@<version>`, but from the .crate files `publish-crates.mjs --package`
// wrote instead of crates.io: so a release can test what `cargo install` will
// fetch before anything is published.
//
//   node dev/scripts/install-packaged-crate.mjs <crates dir> <crate> <install root>
//
// crates.io is replaced by one directory source holding the packaged Jazz
// crates (unpacked, each checked against its .crate's sha256) and the
// third-party crates their lockfile names (`cargo vendor`). The install then
// runs offline, outside the repository (no workspace, no .cargo/config.toml,
// no [patch]), with the packaged Cargo.lock (--locked), whose checksums for the
// Jazz crates must be those .crate files. A file missing from a package, a
// dependency that only resolves inside the workspace or a lockfile that
// doesn't match the packages fails here, as it would for users.
//
// The binary lands in <install root>/bin. CARGO_TARGET_DIR, if set, is used
// for the build.

import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { cpSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

function run(command, args, options = {}) {
  console.log(`==> ${command} ${args.join(" ")}`);
  const result = spawnSync(command, args, { stdio: "inherit", ...options });
  if (result.status !== 0) throw new Error(`${command} ${args[0]} failed (exit ${result.status})`);
}

/** `{ name, version }` from `<name>-<version>.crate`, versions being semver. */
export function parseCrateFile(file) {
  const match = file.match(/^(.+?)-(\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.+-]*)?)\.crate$/);
  if (!match) throw new Error(`${file} is not <name>-<version>.crate`);
  return { name: match[1], version: match[2] };
}

function main() {
  const [cratesDir, crate, installRoot] = process.argv.slice(2);
  if (!cratesDir || !crate || !installRoot)
    throw new Error("Usage: install-packaged-crate.mjs <crates dir> <crate> <install root>");

  const crates = readdirSync(cratesDir)
    .filter((file) => file.endsWith(".crate"))
    .map((file) => ({ file: resolve(cratesDir, file), ...parseCrateFile(file) }));
  const root = crates.find((c) => c.name === crate);
  if (!root) throw new Error(`${cratesDir} has no ${crate}-<version>.crate`);

  // Outside the repository, so nothing of the workspace applies.
  const work = mkdtempSync(join(tmpdir(), "jazz-packaged-crates-"));
  const registry = join(work, "registry");
  mkdirSync(registry);
  for (const { file, name, version } of crates) {
    run("tar", ["-xzf", file, "-C", registry]);
    // A directory source checks a package against the lockfile by this sum,
    // which for a registry crate is the .crate file's sha256.
    const sum = createHash("sha256").update(readFileSync(file)).digest("hex");
    writeFileSync(
      join(registry, `${name}-${version}`, ".cargo-checksum.json"),
      JSON.stringify({ files: {}, package: sum }),
    );
  }

  // The third-party crates the packaged lockfile names, from crates.io. The
  // Jazz crates aren't there yet, so a scratch copy of the root resolves them
  // from the unpacked packages ([patch], which `cargo vendor` doesn't copy);
  // --no-delete keeps them in the registry.
  const scratch = join(work, "scratch");
  cpSync(join(registry, `${root.name}-${root.version}`), scratch, { recursive: true });
  const patches = crates
    .filter((c) => c !== root)
    .flatMap(({ name, version }) => [
      "--config",
      `patch.crates-io.${name}.path=${JSON.stringify(join(registry, `${name}-${version}`))}`,
    ]);
  run("cargo", [...patches, "vendor", "--versioned-dirs", "--no-delete", registry], {
    cwd: scratch,
    stdio: ["ignore", "ignore", "inherit"],
  });

  run(
    "cargo",
    [
      "--config",
      'source.crates-io.replace-with="jazz-packaged"',
      "--config",
      `source.jazz-packaged.directory=${JSON.stringify(registry)}`,
      "install",
      "--locked",
      "--offline",
      "--root",
      resolve(installRoot),
      `${root.name}@=${root.version}`,
    ],
    { cwd: work },
  );
}

if (import.meta.url === `file://${process.argv[1]}`) {
  try {
    main();
  } catch (error) {
    console.error(error.message);
    process.exit(1);
  }
}
