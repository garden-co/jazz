import { readdir, rm } from "node:fs/promises";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

// svelte-package emits all files under its input, including tests and their maps.
let removed = 0;
for (const dir of ["src", "types"]) {
  const output = fileURLToPath(new URL(`../dist/${dir}/`, import.meta.url));
  for (const entry of await readdir(output, { recursive: true, withFileTypes: true })) {
    if (!entry.isFile()) continue;
    if (!entry.name.includes(".test.") && !entry.name.startsWith("test-helpers.svelte.")) continue;
    await rm(join(entry.parentPath, entry.name));
    removed++;
  }
}

if (removed) console.log(`[build:svelte] removed ${removed} test output files`);
