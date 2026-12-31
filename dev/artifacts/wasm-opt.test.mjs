import assert from "node:assert/strict";
import { mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { delimiter, join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { prependPath } from "./build.mjs";
import { BINARYEN, RELEASES, WASM_OPT_VERSION, wasmOptBinDir } from "./wasm-opt.mjs";

test("an archive that doesn't match its pinned SHA-256 is refused and leaves nothing behind", () => {
  const cacheDir = mkdtempSync(join(tmpdir(), "jazz-wasm-opt-"));
  try {
    const urls = [];
    assert.throws(
      () =>
        wasmOptBinDir({
          cacheDir,
          platform: "linux-x64",
          fetchArchive: (url, file) => {
            urls.push(url);
            writeFileSync(file, "not binaryen");
          },
        }),
      /has SHA-256 [0-9a-f]{64}, expected 0a183623/,
    );
    assert.deepEqual(urls, [
      `https://github.com/WebAssembly/binaryen/releases/download/${BINARYEN}/binaryen-${BINARYEN}-x86_64-linux.tar.gz`,
    ]);
    assert.deepEqual(readdirSync(cacheDir), []);
  } finally {
    rmSync(cacheDir, { recursive: true, force: true });
  }
});

test("a platform without a pinned release is refused", () => {
  assert.throws(() => wasmOptBinDir({ platform: "sunos-x64" }), /no pinned release for sunos-x64/);
});

test("every pinned release has a full SHA-256, and the version string names BINARYEN", () => {
  for (const [name, sha256] of Object.values(RELEASES))
    assert.match(sha256, /^[0-9a-f]{64}$/, name);
  assert.ok(WASM_OPT_VERSION.endsWith(`(${BINARYEN})`));
});

test("the pinned directory comes first on PATH, under the name the environment uses", () => {
  const env = { Path: "/usr/bin" };
  prependPath(env, "/pinned");
  assert.deepEqual(env, { Path: `/pinned${delimiter}/usr/bin` });
  const empty = {};
  prependPath(empty, "/pinned");
  assert.deepEqual(empty, { PATH: "/pinned" });
});

test("every WASM build that runs wasm-opt gets it from wasm-opt.mjs", () => {
  const read = (path) =>
    readFileSync(fileURLToPath(new URL(`../../${path}`, import.meta.url)), "utf8");
  assert.match(read("dev/artifacts/build.mjs"), /prependPath\(buildEnv, wasmOptBinDir\(\)\)/);
  for (const path of ["crates/jazz-wasm/size-build.mjs", "dev/benchmarks/wasm-size/build.sh"]) {
    assert.match(read(path), /dev\/artifacts\/wasm-opt\.mjs/);
    assert.doesNotMatch(read(path), /version_\d/);
  }
});

test("the size-tuned builds keep tail calls out of the WASM a Worker loads", () => {
  const build = readFileSync(
    fileURLToPath(new URL("../../crates/jazz-wasm/size-build.mjs", import.meta.url)),
    "utf8",
  );
  // The last flag wins, so it has to follow --all-features.
  assert.match(build, /"--all-features",[^"]*"--disable-tail-call",/);
});
