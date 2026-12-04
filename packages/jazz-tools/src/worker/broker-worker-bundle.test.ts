import { describe, expect, it } from "vitest";
import { execFile } from "node:child_process";
import { access, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { gzipSync } from "node:zlib";

const execFileAsync = promisify(execFile);

describe("broker worker packaging", () => {
  it("the package bundling script emits a self-contained shipped worker", async () => {
    const packageRoot = fileURLToPath(new URL("../..", import.meta.url));
    const bundleScript = fileURLToPath(
      new URL("../../scripts/bundle-broker-worker.mjs", import.meta.url),
    );
    const outputDir = await mkdtemp(join(tmpdir(), "jazz-broker-worker-bundle-"));
    const outfile = join(outputDir, "jazz-broker-worker.js");
    const wasmOutfile = join(outputDir, "jazz_wasm_bg.wasm");
    const pkgPath = fileURLToPath(new URL("../../package.json", import.meta.url));
    const pkg = JSON.parse(await readFile(pkgPath, "utf8"));
    expect(pkg.scripts["build:runtime"]).toContain("bundle-broker-worker");

    try {
      // Tests must not regenerate the public worker: TypeScript CI starts its
      // browser consumers alongside this node suite. A private output also
      // ensures this remains a genuine bundling receipt rather than inspecting
      // a prior package build.
      await execFileAsync(process.execPath, [bundleScript, "--out-dir", outputDir], {
        cwd: packageRoot,
      });

      const source = await readFile(outfile, "utf8");
      // Consumer bundlers copy this indirectly constructed SharedWorker URL
      // verbatim, so any remaining relative import would 404 in production.
      expect(source).not.toMatch(/\bfrom\s*["']\.\.?\//);
      expect(source).not.toMatch(/\bimport\s*\(\s*["']\.\.?\//);
      expect(source).toMatch(/onconnect/);
      // Next.js/Turbopack serves this file byte for byte, so it ships
      // minified: 114 KB gzip when this budget was set, 174 KB unminified.
      // The worker carries both the plain and the full WASM build's glue
      // (about 10 KB gzip for the second), so the budget is 140 KB.
      expect(gzipSync(source, { level: 9 }).length).toBeLessThan(140 * 1024);
      // The cancellation-race scheduler belongs to the browser test entry,
      // not a same-origin client-visible production worker protocol.
      expect(source).not.toContain("foreground-node-lease-test-allocated");
      expect(source).not.toContain("foreground-node-lease-test-queued");
      expect(source).not.toContain("testDelayBeforeLeaseAllocationMs");
      expect(source).not.toContain("testDelayAfterLeaseAllocationMs");
      await expect(access(wasmOutfile)).resolves.toBeUndefined();
      expect((await stat(wasmOutfile)).size).toBeGreaterThan(0);
    } finally {
      await rm(outputDir, { recursive: true, force: true });
    }
  });

  it("rejects a test child attempting to replace the sealed public worker", async () => {
    const packageRoot = fileURLToPath(new URL("../..", import.meta.url));
    const bundleScript = fileURLToPath(
      new URL("../../scripts/bundle-broker-worker.mjs", import.meta.url),
    );
    await expect(
      execFileAsync(process.execPath, [bundleScript], {
        cwd: packageRoot,
        env: { ...process.env, JAZZ_TEST_SEALED_TOOLS_DIST: "1" },
      }),
    ).rejects.toMatchObject({
      stderr: expect.stringContaining("worker output is sealed for concurrent tests"),
    });
  });

  it("does not let an ambient sealed WASM path steer an ordinary worker bundle", async () => {
    const packageRoot = fileURLToPath(new URL("../..", import.meta.url));
    const bundleScript = fileURLToPath(
      new URL("../../scripts/bundle-broker-worker.mjs", import.meta.url),
    );
    const outputDir = await mkdtemp(join(tmpdir(), "jazz-broker-worker-normal-"));
    const fakeSealedPackage = await mkdtemp(join(tmpdir(), "jazz-broker-worker-sealed-"));
    try {
      await writeFile(
        join(fakeSealedPackage, "jazz_wasm.js"),
        'throw new Error("ordinary bundle used ambient sealed WASM path");\n',
      );
      await execFileAsync(process.execPath, [bundleScript, "--out-dir", outputDir], {
        cwd: packageRoot,
        env: {
          ...process.env,
          JAZZ_CORRECTNESS_ARTIFACT_RUN: "0",
          JAZZ_CORRECTNESS_WASM_PACKAGE: fakeSealedPackage,
        },
      });
      await expect(access(join(outputDir, "jazz-broker-worker.js"))).resolves.toBeUndefined();
      await expect(access(join(outputDir, "jazz_wasm_bg.wasm"))).resolves.toBeUndefined();
    } finally {
      await rm(outputDir, { recursive: true, force: true });
      await rm(fakeSealedPackage, { recursive: true, force: true });
    }
  });
});
