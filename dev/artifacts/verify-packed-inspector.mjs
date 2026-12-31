#!/usr/bin/env node
// Check that a packed jazz-tools carries the Inspector: the overlay's embedded
// build, and the module createJazz serves it from at <basePath>/inspect/
// (which ships wherever the code does).
import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";

const uiModule = "dist/backend/inspector-ui-files.js";

export function verifyPackedInspector(tarball) {
  const tar = (...args) =>
    execFileSync("tar", args, { encoding: "utf8", maxBuffer: 64 * 1024 * 1024 });
  const files = new Set(tar("-tf", tarball).split("\n"));
  for (const name of [
    "dist/dev/inspector-overlay/embedded/embedded.html",
    "dist/dev/inspector-overlay/embedded/backend.html",
    uiModule,
  ])
    if (!files.has(`package/${name}`)) throw new Error(`packed jazz-tools is missing ${name}`);
  // The TypeScript build emits an empty placeholder, which staging replaces.
  if (!tar("-xOf", tarball, `package/${uiModule}`).includes('"backend.html":'))
    throw new Error(`packed jazz-tools has no Inspector UI in ${uiModule}`);
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  try {
    if (process.argv.length !== 3) throw new Error("usage: verify-packed-inspector.mjs <tarball>");
    verifyPackedInspector(process.argv[2]);
    console.log("Packed Inspector verified");
  } catch (error) {
    console.error(error.message);
    process.exitCode = 1;
  }
}
