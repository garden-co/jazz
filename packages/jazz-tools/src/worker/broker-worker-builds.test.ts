// The broker worker carries the glue of both WASM builds, the full one and the
// plain one (no end-to-end encryption), with both binaries beside it. A worker
// realm loads one of them, named by the realm.
import { describe, expect, it } from "vitest";
import { execFile } from "node:child_process";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

const execFileAsync = promisify(execFile);

describe("the broker worker's WASM builds", () => {
  it("carries each build's glue, passed as its own module, and ships both binaries", async () => {
    const packageRoot = fileURLToPath(new URL("../..", import.meta.url));
    const bundleScript = fileURLToPath(
      new URL("../../scripts/bundle-broker-worker.mjs", import.meta.url),
    );
    const outputDir = await mkdtemp(join(tmpdir(), "jazz-broker-worker-builds-"));
    try {
      await execFileAsync(process.execPath, [bundleScript, "--out-dir", outputDir], {
        cwd: packageRoot,
      });
      const source = await readFile(join(outputDir, "jazz-broker-worker.js"), "utf8");
      // One wasm-bindgen import object per build.
      expect(source.match(/\{__proto__:null,__wbg/g)).toHaveLength(2);
      for (const [module, wasm] of [
        ["./jazz_wasm_bg.js", "jazz_wasm_bg.wasm"],
        ["./jazz_wasm_plain_bg.js", "jazz_wasm_plain_bg.wasm"],
      ]) {
        expect(source).toContain(`${JSON.stringify(module)}:{__proto__:null,__wbg`);
        // Each glue's URL for its own binary, which ships beside the worker.
        expect(source).toContain(`new URL("${wasm}",import.meta.url)`);
        expect((await readFile(join(outputDir, wasm))).length).toBeGreaterThan(0);
      }
    } finally {
      await rm(outputDir, { recursive: true, force: true });
    }
  });
});
