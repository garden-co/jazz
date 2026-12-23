import { join } from "node:path";
import { rm } from "node:fs/promises";
import { fileURLToPath } from "node:url";

const distDir = fileURLToPath(new URL("../dist", import.meta.url));

export async function cleanDist(path = distDir) {
  if (process.env.JAZZ_TEST_SEALED_TOOLS_DIST === "1") {
    throw new Error(
      "jazz-tools dist is sealed for concurrent tests; rebuild it before launching suites, not from a test child",
    );
  }
  await rm(path, { recursive: true, force: true });
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  if (process.argv.includes("--svelte")) {
    // svelte-package shares dist with the runtime. Only clear its two output trees.
    await cleanDist(join(distDir, "src"));
    await cleanDist(join(distDir, "types"));
  } else {
    await cleanDist();
  }
}
