import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import test from "node:test";

const root = resolve(new URL("../../..", import.meta.url).pathname);
const read = (path) => readFileSync(resolve(root, path), "utf8");

test("every direct Node/browser correctness entrypoint uses the one sealed consumer runner", () => {
  const packages = [
    "packages/jazz-tools/package.json",
    "packages/inspector/package.json",
    "examples/band-chat/apps/nextjs-betterauth/package.json",
    "examples/auth-workos-chat/package.json",
  ];
  for (const path of packages) {
    const pkg = JSON.parse(read(path));
    assert.match(
      pkg.scripts["test:browser"],
      /run-correctness-consumer\.mjs --/,
      `${path} bypasses the producer-manifest admission boundary`,
    );
    assert.doesNotMatch(
      pkg.scripts["test:browser"],
      /verify-correctness-test-artifacts\.mjs\s*&&|^\s*(?:vitest|pnpm\s+test:topology)/,
      `${path} retains a direct mutable-artifact browser command`,
    );
  }

  const recordPlayer = JSON.parse(read("examples/record-player/apps/next-betterauth/package.json"));
  assert.match(recordPlayer.scripts["test:topology"], /run-correctness-consumer\.mjs --/);
  assert.equal(recordPlayer.scripts["test:browser"], "pnpm test:topology");

  const focused = read("packages/jazz-tools/scripts/test-browser-focused.mjs");
  assert.match(focused, /run-correctness-consumer\.mjs/);
  assert.doesNotMatch(focused, /verify-correctness-test-artifacts\.mjs/);

  const aggregate = read("dev/gates/run-ts-consumers.mjs");
  assert.match(aggregate, /runCorrectnessConsumer\(/);
  assert.match(aggregate, /rootDir: root/);
  assert.doesNotMatch(aggregate, /env:\s*process\.env/);
});

test("Turbo preserves the private admission capability for nested concurrent consumers", () => {
  const turbo = JSON.parse(read("turbo.json"));
  const privateCapability = [
    "JAZZ_CORRECTNESS_CONSUMER_CAPABILITY",
    "JAZZ_CORRECTNESS_CONSUMER_TOKEN",
  ];
  assert.deepEqual(turbo.tasks.test.passThroughEnv.slice(-2), privateCapability);
  for (const name of privateCapability) {
    assert.equal(
      turbo.tasks["jazz-tools#build"].passThroughEnv.includes(name),
      false,
      `${name} must be scoped to the admitted test process tree`,
    );
  }
});

const recordPlayerConfig = "examples/record-player/apps/next-betterauth/vitest.config.browser.ts";
const recordPlayerProviderConfig =
  "examples/record-player/apps/next-betterauth/vitest.config.provider.ts";
const recordPlayerUnitConfig = "examples/record-player/apps/next-betterauth/vitest.config.unit.ts";
test("parallel RecordPlayer browser topology retries occupied Vitest API ports", () => {
  const config = read(recordPlayerConfig);
  assert.match(
    config,
    /api:\s*\{\s*port:\s*63318,\s*strictPort:\s*false\s*\}/,
    "a preferred port cannot be reserved against other projects probing the default range",
  );
});

test("parallel RecordPlayer Vitest projects own disjoint Vite caches", () => {
  const topology = read(recordPlayerConfig);
  const provider = read(recordPlayerProviderConfig);
  const unit = read(recordPlayerUnitConfig);
  assert.match(topology, /cacheDir:\s*["']node_modules\/.vite-record-player-topology["']/);
  assert.match(provider, /cacheDir:\s*["']node_modules\/.vite-record-player-provider["']/);
  assert.match(unit, /cacheDir:\s*["']node_modules\/.vite-record-player-unit["']/);
  const packageJson = JSON.parse(read("examples/record-player/apps/next-betterauth/package.json"));
  assert.match(packageJson.scripts["test:unit"], /--config vitest\.config\.unit\.ts/);
});

test("sealed consumers select content-addressed artifact paths rather than worktree pointers", () => {
  const runner = read("dev/gates/run-correctness-consumer.mjs");
  const producer = read("dev/artifacts/correctness-artifact-producer.mjs");
  for (const variable of ["JAZZ_CORRECTNESS_WASM_PACKAGE", "JAZZ_CORRECTNESS_NAPI_BINDING"])
    assert.match(producer, new RegExp(variable));
  assert.match(runner, /correctnessArtifactConsumerEnvironment/);

  const binding = read("crates/jazz-napi/native-binding.cjs");
  assert.match(binding, /JAZZ_CORRECTNESS_ARTIFACT_RUN/);
  assert.ok(
    binding.indexOf('if (process.env.JAZZ_CORRECTNESS_ARTIFACT_RUN === "1")') <
      binding.indexOf("else if (existsSync(pointer))"),
    "sealed binding selection must precede the ordinary generated-pointer fallback",
  );
  assert.doesNotMatch(
    binding,
    /correctness-native-binding\.pointer\.cjs/,
    "a residual correctness pointer must never steer an ordinary local/package load",
  );

  const worker = read("packages/jazz-tools/scripts/bundle-broker-worker.mjs");
  assert.match(worker, /JAZZ_CORRECTNESS_WASM_PACKAGE/);
  assert.match(worker, /JAZZ_CORRECTNESS_ARTIFACT_RUN/);
  assert.ok(
    worker.indexOf("const sealedWasmPackage") <
      worker.indexOf("if (correctnessArtifactRun && !sealedWasmPackage)"),
    "worker bundling must reject an explicit correctness run without its sealed WASM package",
  );
  assert.doesNotMatch(
    worker,
    /readCorrectnessArtifactSnapshot/,
    "ordinary worker bundling must not pair workspace glue with an ignored correctness snapshot",
  );

  for (const config of [
    "packages/jazz-tools/vitest.config.ts",
    "packages/jazz-tools/vitest.config.browser.ts",
    "packages/jazz-tools/vitest.config.react.ts",
    "packages/jazz-tools/vitest.config.solid.ts",
    "packages/jazz-tools/vitest.config.svelte.ts",
    "examples/band-chat/apps/nextjs-betterauth/vitest.config.browser.ts",
    "examples/record-player/apps/next-betterauth/vitest.config.browser.ts",
    "examples/auth-workos-chat/vitest.config.browser.ts",
  ]) {
    const source = read(config);
    assert.match(source, /JAZZ_CORRECTNESS_WASM_PACKAGE/);
    assert.match(source, /"jazz-wasm"/);
  }
  const testRuntime = read("packages/jazz-tools/src/runtime/testing/wasm-runtime-test-utils.ts");
  assert.match(testRuntime, /JAZZ_CORRECTNESS_WASM_PACKAGE/);
  for (const config of ["packages/inspector/vitest.config.ts", "packages/inspector/vite.config.ts"])
    assert.match(read(config), /JAZZ_CORRECTNESS_WASM_PACKAGE/);
});

test("every direct Jazz Tools Vitest consumer is sealed before it runs", () => {
  const pkg = JSON.parse(read("packages/jazz-tools/package.json"));
  for (const name of [
    "test:node",
    "test:topology-fixture",
    "test:react",
    "test:solid",
    "test:svelte",
    "test:browser",
    "test:browser:storage-quota",
  ])
    assert.match(
      pkg.scripts[name],
      /run-correctness-consumer\.mjs --/,
      `${name} bypasses the producer-manifest admission boundary`,
    );
});

test("performance benchmarks remain on their explicit release-artifact boundary", () => {
  const pkg = JSON.parse(read("packages/jazz-tools/package.json"));
  for (const name of ["bench:abstract:node", "bench:abstract:browser", "bench:realistic:browser"]) {
    assert.doesNotMatch(pkg.scripts[name], /run-correctness-consumer\.mjs/);
    assert.match(pkg.scripts[name], /vitest run/);
  }
  const browserConfig = read("packages/jazz-tools/vitest.config.browser.ts");
  assert.match(browserConfig, /performanceArtifactRun/);
  assert.match(browserConfig, /sealedWasmPackage \|\| performanceArtifactRun/);
});

test("every correctness snapshot artifact has an actual runtime consumer", () => {
  const producer = read("dev/artifacts/correctness-artifact-producer.mjs");
  assert.match(producer, /JAZZ_CORRECTNESS_WASM_PACKAGE/);
  assert.match(producer, /JAZZ_CORRECTNESS_NAPI_BINDING/);
  assert.doesNotMatch(producer, /JAZZ_CORRECTNESS_CLI|cliArtifact|cliFingerprint/);
  assert.match(read("packages/jazz-tools/vitest.config.ts"), /JAZZ_CORRECTNESS_WASM_PACKAGE/);
  assert.match(read("crates/jazz-napi/native-binding.cjs"), /JAZZ_CORRECTNESS_NAPI_BINDING/);
});

test("sealed consumers alias the plain WASM build before the full one", () => {
  // A `jazz-wasm` alias also rewrites `jazz-wasm/plain` (to a path below the
  // full build's glue), so the plain alias has to come first.
  for (const config of [
    "packages/jazz-tools/vitest.config.ts",
    "packages/jazz-tools/vitest.config.browser.ts",
    "packages/jazz-tools/vitest.config.react.ts",
    "packages/jazz-tools/vitest.config.solid.ts",
    "packages/jazz-tools/vitest.config.svelte.ts",
    "packages/inspector/vitest.config.ts",
    "packages/inspector/vite.config.ts",
    "examples/band-chat/apps/nextjs-betterauth/vitest.config.browser.ts",
    "examples/record-player/apps/next-betterauth/vitest.config.browser.ts",
    "examples/auth-workos-chat/vitest.config.browser.ts",
    "examples/nextjs-csr-ssr/next.config.ts",
  ]) {
    const source = read(config);
    assert.match(source, /JAZZ_CORRECTNESS_WASM_PLAIN_PACKAGE/, config);
    const plain = source.search(/"jazz-wasm\/plain"/);
    const full = source.search(/"jazz-wasm"(?!\/)/);
    assert.ok(plain >= 0, `${config} aliases jazz-wasm/plain`);
    assert.ok(full > plain, `${config} aliases jazz-wasm/plain before jazz-wasm`);
    assert.match(source, /jazz_wasm_plain\.js/, config);
  }
});
