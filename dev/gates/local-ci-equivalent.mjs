#!/usr/bin/env node
/**
 * The executable correctness/build commands shared by CI and local development.
 *
 * `--ci-equivalent` is deliberately strict: it runs every named command
 * partition invoked by .github/workflows/ci-suite.yml. GitHub schedules those
 * partitions concurrently; this local entry point serializes them so one
 * checkout can reuse its Cargo/artifact caches safely. It is command-equivalent
 * to CI, not a claim that it reproduces GitHub credentials or runner images.
 *
 * The default is `--focused`, which is intentionally smaller and prints that it
 * is NOT CI-equivalent. Never describe it as a full CI result.
 */

import { spawn } from "node:child_process";
import { existsSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { fileURLToPath } from "node:url";
import { dirname, join, resolve } from "node:path";
import { performance } from "node:perf_hooks";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "../..");

export const RUST_WORKSPACE_TARGETS = Object.freeze([
  "--lib",
  "--bins",
  "--tests",
  "--examples",
  "--benches",
]);
export const RUST_CI_FEATURES =
  "jazz-core/testing,jazz-core/transport-compression-zstd,jazz-server/test,jazz-tools/test,jazz-app-support/axum,jazz-app-support/test-relay";

// CI setup supplies this one coordination input. Every other JAZZ_* variable
// is a test, fixture, benchmark, timeout, or assertion control and would make
// a local exact-partition result mean something different from GitHub CI.
export const ALLOWED_INHERITED_CI_JAZZ_ENV = Object.freeze(["JAZZ_TEST_ARTIFACT_LOCK_PATH"]);
const allowedInheritedCiJazzEnv = new Set(ALLOWED_INHERITED_CI_JAZZ_ENV);

/** The CI-suite job that invokes each named partition. */
export const ciPartitionJobs = Object.freeze({
  lint: "lint",
  // Merge groups run a Rust suite as its numbered shards, every other full run
  // as the one unnumbered partition (ci-suite.yml's split-rust input).
  "rust-workspace": "test-rust-workspace",
  "rust-workspace-1": "test-rust-workspace",
  "rust-workspace-2": "test-rust-workspace",
  "rust-binding-encryption": "test-wasm-durable-object",
  "rust-core-plain": "test-storage-compat",
  "rust-differential": "test-storage-compat",
  "storage-compat": "test-storage-compat",
  "durable-object-limits": "test-durable-object-limits",
  "durable-object-limits-1": "test-durable-object-limits",
  "durable-object-limits-2": "test-durable-object-limits",
  "wasm-durable-object": "test-wasm-durable-object",
  // One test-ts matrix job per TypeScript shard (see typescriptPartitions).
  "typescript-tools-node-1": "test-ts",
  "typescript-tools-node-2": "test-ts",
  "typescript-tools-other": "test-ts",
  "typescript-browser-1": "test-ts",
  "typescript-browser-2": "test-ts",
  "typescript-packages": "test-ts",
  "typescript-examples": "test-ts",
  "next-trace-decide": "test-next-trace",
  "next-trace": "test-next-trace",
  "react-native": "test-react-native",
  "jazz-ffi-bindings": "test-jazz-ffi-bindings",
  "crates-package": "test-crates-package",
  go: "test-go",
  "go-ts-backend": "test-go-ts-backend",
  kotlin: "test-kotlin",
  "kotlin-android": "test-kotlin-android",
  "kotlin-android-emulator": "test-kotlin-android-emulator",
  "text-merge-changes": "text-merge-changes",
  "text-merge-corpus-macos": "test-text-merge-corpus-macos",
  "text-merge-corpus-windows": "test-text-merge-corpus-windows",
  "warm-native-builds": "warm-native-builds",
});

/** The published API crates whose docs CI builds with warnings denied (`Rust API rustdoc`). */
export const RUSTDOC_PACKAGES = Object.freeze([
  "jazz-app-support",
  "jazz-codegen",
  "jazz-ffi",
  "jazz-native-transport",
  "jazz-core",
  "jazz-server",
]);

// Where the workspace Rust tests' read worker pools tally the pooled
// answers shadow mode checked, one count per line (summed into the log).
export const SHADOW_TALLY = join(tmpdir(), `jazz-read-workers-shadow-${process.pid}.tally`);

/** The checks a shadow-mode run tallied in `path`: the sum of its lines. */
export function shadowChecks(path) {
  if (!existsSync(path)) return 0;
  return readFileSync(path, "utf8")
    .split("\n")
    .reduce((sum, line) => sum + (Number.parseInt(line, 10) || 0), 0);
}

const command = (label, executable, args, options = {}) =>
  Object.freeze({ label, executable, args: Object.freeze(args), ...options });

// Build with dev/t's exact selection (`--no-default-features`, the same
// features): the oracle's integration test then links the `jazz` library
// storage-compat's dev/t receipts just built in the same job, instead of a
// second, otherwise identical build of it.
const differentialCommand = command("bounded maintained-vs-one-shot differential oracle", "bash", [
  "-lc",
  String.raw`set -euo pipefail
test_binary="$(cargo test -p jazz-core --test maintained_differential --no-default-features --features testing,transport-compression-zstd --no-run --message-format=json | node -e '
  const readline = require("node:readline");
  let executable;
  const lines = readline.createInterface({ input: process.stdin });
  lines.on("line", (line) => {
    try {
      const message = JSON.parse(line);
      if (message.reason === "compiler-artifact" && message.target.name === "maintained_differential" && message.executable)
        executable = message.executable;
    } catch {}
  });
  lines.on("close", () => {
    if (!executable) process.exitCode = 1;
    else console.log(executable);
  });
')"
test -x "$test_binary"
timeout 60s env \
  JAZZ_SEED=11 \
  JAZZ_DIFFERENTIAL_CHURN_DEPTHS=10,1000 \
  JAZZ_DIFFERENTIAL_STEP_COUNT=60 \
  "$test_binary" maintained_one_shot_differential_oracle --exact --ignored`,
]);

// The TypeScript suites run as shards of run-ts-tests.sh, one CI job each, so
// the longest one (not their sum) sets test-ts's wall time. Every shard
// produces (or reuses) the sealed native pair and admits it the same way; the
// shards' suites together are exactly run-ts-tests.sh's `all`
// (dev/gates/test/ts-shards.test.mjs).
const typescriptConsumers = (shard) =>
  command("TypeScript consumers", "pnpm", ["test:typescript-consumers", "--shard", shard], {
    // The consumer runner intentionally supports command overrides for its
    // own harness tests. A CI-equivalent invocation must not inherit one.
    env: { JAZZ_REQUIRE_CI_TEST_COMMANDS: "1" },
  });
const typescriptPrelude = Object.freeze([
  command("native correctness-artifact producer", "node", [
    "dev/gates/ensure-correctness-artifacts.mjs",
  ]),
  command("preinstalled Chromium", "pnpm", [
    "exec",
    "playwright",
    "install",
    "--dry-run",
    "chromium",
  ]),
]);
export const TYPESCRIPT_SHARDS = Object.freeze([
  "tools-node-1",
  "tools-node-2",
  "tools-other",
  "browser-1",
  "browser-2",
  "packages",
]);
// tools-other runs jazz-tools' Durable Object suite, whose host build
// (fat-LTO cargo plus wasm-opt) is minutes; it starts alongside the producer
// instead of after the suites' preparation. Merge groups build that host at
// wasm-opt -O1; build-jazz-packages.yml and nightly run the same suite on the
// -Oz host that ships (dev/gates/ensure-artifacts-and-durable-object-host.mjs).
const producerAndDurableObjectHost = command(
  "native correctness-artifact producer and Durable Object host",
  "node",
  ["dev/gates/ensure-artifacts-and-durable-object-host.mjs"],
);
const typescriptPartitions = Object.freeze({
  ...Object.fromEntries(
    TYPESCRIPT_SHARDS.map((shard) => [
      `typescript-${shard}`,
      Object.freeze(
        shard === "tools-other"
          ? [
              producerAndDurableObjectHost,
              ...typescriptPrelude.slice(1),
              typescriptConsumers(shard),
            ]
          : [...typescriptPrelude, typescriptConsumers(shard)],
      ),
    ]),
  ),
  // The examples shard runs no suite of its own; it admits the prepared
  // surface, then runs these against it.
  "typescript-examples": Object.freeze([
    ...typescriptPrelude,
    typescriptConsumers("examples"),
    // An exact, named historical-storage receipt rather than an incidental
    // member of the broad browser suite: a green TypeScript partition must mean
    // current code handled the pinned real-browser corpora as designed (opens
    // and appends to the current linear-history corpus, refuses pre-linear
    // roots with a typed error).
    command("browser storage compatibility corpus", "pnpm", [
      "--dir",
      "packages/jazz-tools",
      "test:browser:focused",
      "--",
      "tests/browser/indexeddb-jazz-compat.test.ts",
    ]),
    // Vitest strips types without checking them, so without this step an
    // example can break against a jazz-tools API change while its tests pass.
    // It runs last, against the jazz-tools build the consumers produced.
    command("example typecheck", "pnpm", [
      "--recursive",
      "--no-bail",
      "--workspace-concurrency=4",
      "--filter",
      "./examples/**",
      "run",
      "typecheck",
    ]),
    // A stale or missing jazz.generated.ts otherwise shows only when a backend
    // starts: `jazz-tools generate --check` in every example app, with the
    // CLI and the sealed jazz-napi this partition built.
    command("example bindings", "node", [
      "dev/gates/run-correctness-consumer.mjs",
      "--",
      "node",
      "dev/gates/example-bindings.mjs",
    ]),
    // A Durable Object host runs jazz-server's engine on wasm32, without
    // its native host; this partition's toolchain builds wasm32.
    command("jazz-server's engine for wasm32", "cargo", [
      "check",
      "-p",
      "jazz-server",
      "--no-default-features",
      "--lib",
      "--target",
      "wasm32-unknown-unknown",
    ]),
  ]),
});

/**
 * Merge groups run each whole-workspace Rust suite as this many jobs. Nextest's
 * hash partitions split it: every job builds the same test binaries and runs
 * its share of the tests, and together the shares are the whole suite, each
 * test once (dev/gates/test/nextest-partitions.test.mjs).
 */
export const RUST_SHARDS = 2;

/**
 * Both layouts of a Rust suite: `name`, all of it in one job, and `name-1` to
 * `name-n`, one job per shard. `tests(index)` is a shard's share of the tests,
 * `tests()` all of them. `once` are the suite's other commands, which the first
 * shard runs. Building both layouts here keeps them from running different
 * tests; "both layouts of a Rust suite run the same tests" checks it.
 */
const rustSuite = (name, tests, once) => ({
  [name]: Object.freeze([tests(), ...once]),
  ...Object.fromEntries(
    Array.from({ length: RUST_SHARDS }, (_, i) => [
      `${name}-${i + 1}`,
      Object.freeze([tests(i + 1), ...(i === 0 ? once : [])]),
    ]),
  ),
});

/** The workspace tests: shard `index` (from 1), or all of them. */
const workspaceTests = (index) =>
  command(
    "workspace Rust tests",
    "node",
    [
      "dev/gates/run-rust-tests.mjs",
      ...(index === undefined
        ? []
        : ["--shard-index", String(index), "--shard-count", String(RUST_SHARDS)]),
      "--require-nextest",
      // These benchmark-derived correctness tests run through the broad
      // workspace Nextest selection. Keep their exact selected inventory
      // explicit here: the standalone smoke gate remains available to callers
      // that do not already run this partition.
      "--require-nextest-test",
      "jazz-sim::core_benchmark_smoke=cold_subscription_correctness_smoke",
      "--require-nextest-test",
      "jazz-sim::core_benchmark_smoke=sync_correctness_smoke",
      "--require-nextest-test",
      "jazz-sim::core_benchmark_smoke=validation_correctness_smoke",
      "--require-nextest-test",
      "jazz-sim::core_benchmark_smoke=relation_include_delivery_correctness_smoke",
      "--require-nextest-test",
      "jazz-sim::core_benchmark_smoke=route_subscription_curve_correctness_smoke",
      "--require-nextest-test",
      "jazz-sim::scenario_smoke=s1_saas_smoke",
      "--require-nextest-test",
      "jazz-sim::scenario_smoke=micro_correctness_smoke",
      "--require-nextest-test",
      "jazz-sim::scenario_smoke=s1_saas_db_surface_smoke",
      "--require-nextest-test",
      "jazz-sim::scenario_smoke=s2_canvas_smoke",
      "--require-nextest-test",
      "jazz-sim::scenario_smoke=s3_permissions_smoke",
      "--require-nextest-test",
      "jazz-sim::scenario_smoke=s4_order_processing_smoke_debug_profile",
      "--require-nextest-test",
      "jazz-sim::scenario_smoke=s5_durable_stream_smoke",
      "--require-nextest-test",
      "jazz-sim::scenario_smoke=s7_migrations_smoke",
      "--require-nextest-test",
      "jazz-sim::scenario_smoke=s8_branch_views_smoke",
      "--require-nextest-test",
      "jazz-sim::scenario_smoke=s9_durable_execution_smoke",
      "--timeout-seconds",
      "780",
      "--nextest-profile",
      "jazz-ci",
      "--",
      "--workspace",
      "--lib",
      "--bins",
      "--tests",
      "--features",
      RUST_CI_FEATURES,
    ],
    // Read workers are opt-in; here every file store runs them, and each
    // thin query a worker answers is checked against the store thread's
    // answer.
    {
      env: {
        JAZZ_READ_WORKERS: "auto",
        JAZZ_READ_WORKERS_SHADOW: "1",
        JAZZ_READ_WORKERS_SHADOW_TALLY: SHADOW_TALLY,
      },
      shadowTally: SHADOW_TALLY,
    },
  );

/** The workspace tests under Durable Object SQLite's limits: shard `index` (from 1), or all. */
const durableObjectLimits = (index) =>
  command("Durable Object SQLite limits", "cargo", [
    "nextest",
    "run",
    "--profile",
    "jazz-ci",
    ...(index === undefined ? [] : ["--partition", `hash:${index}/${RUST_SHARDS}`]),
    "--workspace",
    "--features",
    "jazz-core/durable-object-limits",
  ]);

/** Local names for several partitions run in order (not used by CI). */
export const ciPartitionGroups = Object.freeze({
  typescript: Object.freeze(Object.keys(typescriptPartitions)),
});

/**
 * CI partitions are the source of truth for both CI and `--ci-equivalent`.
 * Keep the labels stable: contracts use them to prove a selected failure stops
 * the partition before an unrelated later command can hide it.
 */
/** jazz-text and its frozen conformance corpus, natively on this platform. */
const textMergeCorpus = Object.freeze([
  command("jazz-text and its conformance corpus", "cargo", [
    "test",
    "--release",
    "-p",
    "jazz-text",
    "-p",
    "jazz-text-conformance",
  ]),
  command("the text merge corpus is frozen", "cargo", [
    "run",
    "--release",
    "-p",
    "jazz-text-conformance",
    "--bin",
    "text-merge-corpus",
    "--",
    "frozen",
  ]),
]);

export const ciPartitions = Object.freeze({
  lint: Object.freeze([
    command("format check", "pnpm", ["format:check"]),
    command("lint", "pnpm", ["lint"]),
    // jazz-server's engine without its native host (what a Durable Object
    // host runs), with its tests; its wasm32 build is checked in the
    // TypeScript partition, whose toolchain builds jazz-wasm.
    command("jazz-server without its native host", "cargo", [
      "clippy",
      "-p",
      "jazz-server",
      "--no-default-features",
      "--all-targets",
      "--",
      "-D",
      "warnings",
    ]),
    // Ready PRs run only this partition, so it carries the TypeScript
    // typecheck too. The binding declarations it needs are committed.
    command("jazz-tools typecheck", "pnpm", ["--filter", "jazz-tools", "check"]),
    command("crate publication selector contract", "node", [
      "--test",
      "dev/scripts/check-lockstep-versions.test.mjs",
    ]),
    // npm packages, published Rust crates and the Go module share one version.
    command("lockstep versions", "node", ["dev/scripts/check-lockstep-versions.mjs"]),
    // Every tracked path must check out on Windows (the windows-x86_64 release jobs clone the repo).
    command("Windows-valid paths", "node", ["dev/gates/windows-paths.mjs"]),
    command("CI workflow contracts", "pnpm", ["test:ci-workflow"]),
    command("Turbo cache-input contracts", "pnpm", ["test:turbo-cache-inputs"]),
    command("invariant registry", "bash", ["dev/gates/invariant-registry.sh"]),
    command("SPEC issue links", "node", ["dev/gates/spec-open-questions.mjs"]),
    command("changesets release plan", "node", ["dev/gates/changesets.mjs"]),
    command("jazz module layers", "node", ["dev/gates/jazz-module-layers.mjs"]),
    command("actions pinned to commit SHAs", "node", ["dev/gates/actions-pinned.mjs"]),
    // Only clients seal and open encrypted cells: the server never builds
    // with the client's encryption hooks.
    command("server excludes e2ee-client", "node", [
      "dev/gates/server-excludes-e2ee-client.mjs",
      "--self-test",
    ]),
    // The exhaustive target-class compile lives here rather than in front of
    // the TypeScript artifact build: it gates the same push, but no longer
    // delays the longest job's native artifacts by a serial workspace check.
    // It runs as Clippy, so tests, benches and examples are linted under the
    // CI features in the same compile (`pnpm lint` above covers the default
    // features' libs and bins); Clippy checks everything `cargo check` does.
    command("all Rust workspace target classes", "cargo", [
      "clippy",
      "--workspace",
      ...RUST_WORKSPACE_TARGETS,
      "--features",
      RUST_CI_FEATURES,
      "--",
      "-D",
      "warnings",
    ]),
    // The published API crates' docs are their Rust reference: broken
    // intra-doc links (a feature-gated item linked from the default build,
    // a private item linked from a public one) only show in rustdoc, which
    // nothing else runs. One invocation for the default builds, and
    // jazz-app-support again with its feature-gated endpoint.
    command(
      "Rust API rustdoc",
      "cargo",
      ["doc", "--no-deps", ...RUSTDOC_PACKAGES.flatMap((name) => ["-p", name])],
      { env: { RUSTDOCFLAGS: "-D warnings" } },
    ),
    // jazz-core again on its own: in the shared run, cargo unifies its
    // features with what jazz-app-support turns on, which hides links that
    // break in jazz-core's own default build (the one docs.rs builds).
    command("jazz-core rustdoc", "cargo", ["doc", "--no-deps", "-p", "jazz-core"], {
      env: { RUSTDOCFLAGS: "-D warnings" },
    }),
    command(
      "jazz-app-support rustdoc (unstable-endpoint)",
      "cargo",
      ["doc", "-p", "jazz-app-support", "--no-deps", "--features", "unstable-endpoint"],
      { env: { RUSTDOCFLAGS: "-D warnings" } },
    ),
    // Cold-load phase attribution is opt-in and off in every other build, so
    // without this its cfg'd spans and counters would rot unnoticed.
    command("cold-settle attribution compile", "cargo", [
      "check",
      "-p",
      "jazz-sim",
      "--lib",
      "--bins",
      "--tests",
      "--features",
      "cold-settle-attribution",
    ]),
  ]),
  ...rustSuite("rust-workspace", workspaceTests, [
    // jazz-ffi's C ABI test and UniFFI generation (dev/gates/jazz-ffi.sh) run
    // in the jazz-ffi-bindings partition, whose jazz-ffi-compile-bindings.sh
    // starts with it: running it here as well only lengthened this job.
    // Runs after the workspace tests with the same feature selection, so its
    // `cargo nextest list` reuses the test binaries that were just built.
    command("ignored-test inventory", "node", ["dev/gates/ignored-tests.mjs"]),
    command("Nextest partition coverage", "node", [
      "--test",
      "dev/gates/test/nextest-partitions.test.mjs",
    ]),
  ]),
  // The encryption tests of the two bindings and jazz-e2ee's vectors on wasm32.
  // They build without sccache and share nothing with rust-workspace's build,
  // so they run on test-wasm-durable-object's runner, which finishes early,
  // rather than after the workspace tests on the slowest Rust job.
  "rust-binding-encryption": Object.freeze([
    command("jazz-napi encryption tests", "bash", [
      "-lc",
      "unset RUSTC_WRAPPER; exec cargo test -p jazz-napi --lib --features rn-test-bridge",
    ]),
    command("jazz-wasm encryption tests", "bash", [
      "-lc",
      "unset RUSTC_WRAPPER; exec dev/ci/wasm-pack-test.sh --node crates/jazz-wasm",
    ]),
    // The SLH-DSA key-generation vectors on wasm32 under Node, as the
    // browser and Durable Object builds run them. wasm-pack would build every
    // jazz-e2ee test target, and the libsodium cross-checks don't build for
    // wasm32, so cargo runs just these targets under wasm-bindgen's runner.
    command("jazz-e2ee SLH-DSA vectors on wasm32", "bash", [
      "-lc",
      "unset RUSTC_WRAPPER; exec dev/ci/wasm-cargo-test.sh -p jazz-e2ee --lib --test slh_dsa",
    ]),
    command("jazz-e2ee X-Wing vectors on wasm32", "bash", [
      "-lc",
      "unset RUSTC_WRAPPER; exec dev/ci/wasm-cargo-test.sh -p jazz-e2ee --test xwing",
    ]),
    command("jazz-e2ee composite signature vectors on wasm32", "bash", [
      "-lc",
      "unset RUSTC_WRAPPER; exec dev/ci/wasm-cargo-test.sh -p jazz-e2ee --test composite_signature",
    ]),
  ]),
  // Beside the storage corpora, on a runner that finishes early, rather than
  // after the workspace tests: its feature selection needs its own build.
  "rust-core-plain": Object.freeze([
    // Run jazz-core's integration tests without the client encryption hooks,
    // which rust-workspace's run unifies on through its binding crates.
    command("jazz-core integration tests without e2ee-client", "node", [
      "dev/gates/run-rust-tests.mjs",
      "--require-nextest",
      "--timeout-seconds",
      "600",
      "--nextest-profile",
      "jazz-ci",
      "--",
      "-p",
      "jazz-core",
      "--test",
      "integration",
      "--no-default-features",
      "--features",
      "jazz-core/testing",
    ]),
  ]),
  "rust-differential": Object.freeze([differentialCommand]),
  ...typescriptPartitions,
  // Whether a ready PR runs the Next.js trace test (B65-1): it touches how a
  // backend reaches jazz-napi. Writes `run=true|false` to $GITHUB_OUTPUT for
  // the test-next-trace job's later steps; outside a PR it always says run.
  "next-trace-decide": Object.freeze([
    command("Next.js trace decision", "node", ["dev/gates/next-trace.mjs", "--decide"]),
  ]),
  // The Next.js trace test alone. The typescript partition runs it too,
  // inside the jazz-tools package's `test`.
  "next-trace": Object.freeze([
    command("Next.js trace of a createJazz route", "node", ["dev/gates/next-trace.mjs"]),
  ]),
  "react-native": Object.freeze([
    // React Native's bridge is deliberately opt-in. This producer must be
    // separate from the ordinary TypeScript partition so its manifest proves
    // the native bridge was actually present when the RN suite ran.
    command(
      "React Native bridge correctness-artifact producer",
      "pnpm",
      ["build:correctness-artifacts"],
      { env: { JAZZ_RN_TEST_BRIDGE: "1" } },
    ),
    command(
      "admitted Jazz Tools build for React Native",
      "node",
      [
        "dev/gates/run-correctness-consumer.mjs",
        "--",
        "pnpm",
        "exec",
        "turbo",
        "run",
        "build",
        "--filter=jazz-tools",
        "--only",
      ],
      { env: { JAZZ_RN_TEST_BRIDGE: "1" } },
    ),
    command(
      "React Native bridge tests",
      "node",
      [
        "dev/gates/run-correctness-consumer.mjs",
        "--",
        "pnpm",
        "--dir",
        "packages/jazz-tools",
        "exec",
        "vitest",
        "run",
        "--config",
        "vitest.react-native.config.ts",
      ],
      { env: { JAZZ_RN_TEST_BRIDGE: "1" } },
    ),
  ]),
  // The exact browser corpus receipt runs in the TypeScript partition, which
  // already produces and seals the NAPI/WASM pair it needs; building that pair
  // again here only to open one IndexedDB fixture cost ~3 minutes per run.
  "storage-compat": Object.freeze([
    command("native storage compatibility corpus", "bash", ["dev/gates/storage-compat.sh"]),
  ]),
  // The whole suite on native SQLite with Cloudflare Durable Object SQLite's
  // limits (100 bound parameters, 100 KB statements, expression depth 100,
  // ...), so SQL that would fail there fails here.
  // This is `cargo test --workspace` in two commands. Nextest builds the
  // same targets and runs the unit, integration, bin and example tests, but
  // runs test binaries in parallel where cargo test ran them one after
  // another (~200s of a 260s step). Nextest skips doc tests, so the second
  // command runs exactly those. Both use the same --workspace feature
  // selection, so they share one build.
  ...rustSuite("durable-object-limits", durableObjectLimits, [
    command("Durable Object SQLite limits doc tests", "cargo", [
      "test",
      "--doc",
      "--workspace",
      "--features",
      "jazz-core/durable-object-limits",
    ]),
  ]),
  // jazz-wasm's own Durable Object suite in workerd, through Miniflare (the
  // host, its smoke test and R2 large values; crates/jazz-wasm/tests/
  // durable-objects). It needs dev builds with the test-only
  // `durable-object-tests` feature (a panic route, held limits), so it can't
  // reuse the -O1 host tools-other builds; its two builds share one compile.
  "wasm-durable-object": Object.freeze([
    command("jazz-wasm Durable Object suite", "pnpm", [
      "--filter",
      "jazz-wasm",
      "test:durable-objects",
    ]),
  ]),
  // jazz-ffi's generated Kotlin and Swift, compiled with smoke programs and
  // run against the library (needs a JDK and swiftc: the runner image); then
  // the Jazz Swift package, the StagePlan Swift example and the docs Swift
  // snippets on top of it.
  "jazz-ffi-bindings": Object.freeze([
    command("jazz-ffi Kotlin and Swift bindings", "bash", [
      "dev/gates/jazz-ffi-compile-bindings.sh",
    ]),
    command("Jazz Swift package, StagePlan Swift example and docs Swift snippets", "bash", [
      "dev/gates/jazz-swift.sh",
    ]),
  ]),
  // Every crate release-publish.yml publishes packages and builds from its
  // .crate against the others, as crates.io will see them.
  "crates-package": Object.freeze([
    command("cargo package, published crates", "node", [
      "dev/scripts/publish-crates.mjs",
      "--verify",
    ]),
  ]),
  // The Go bindings and the StagePlan Go example (installs Go when the
  // image has none), against jazz-tools' Rust server.
  go: Object.freeze([command("Go bindings", "bash", ["dev/gates/go-bindings.sh"])]),
  // go-cli's suite again against StagePlan's main backend in TypeScript
  // (createJazz), which needs the NAPI/WASM pair and a jazz-tools build. Its
  // own partition and job so that build runs beside the go partition rather
  // than ahead of it.
  "go-ts-backend": Object.freeze([
    command("native correctness-artifact producer", "node", [
      "dev/gates/ensure-correctness-artifacts.mjs",
    ]),
    command("admitted Jazz Tools build for the Go e2e", "node", [
      "dev/gates/run-correctness-consumer.mjs",
      "--",
      "pnpm",
      "exec",
      "turbo",
      "run",
      "build",
      "--filter=jazz-tools",
      "--only",
    ]),
    command(
      "Go bindings against the TypeScript main backend",
      "bash",
      ["dev/gates/go-bindings.sh"],
      {
        env: { JAZZ_GO_TS_MAIN_BACKEND: "only" },
      },
    ),
  ]),
  // Fills the native build cache (dev/artifacts/native-build-cache.mjs) for
  // main's tree: the sealed napi/wasm pair and the Durable Object host, by
  // the very step tools-other runs, so the host is the merge-group (-O1)
  // build whose key merge groups look up. It checks nothing new; the
  // producer still validates and seals what it built.
  "warm-native-builds": Object.freeze([producerAndDurableObjectHost]),
  // jazz-kotlin over jazz-ffi, and the StagePlan Kotlin CLI and the docs todo
  // app's Kotlin snippets end to end against `jazz-tools server`, on the JVM.
  kotlin: Object.freeze([
    command("Kotlin runtime and example", "bash", ["dev/scripts/test-kotlin.sh"]),
  ]),
  // jazz-kotlin-android's AAR built for arm64-v8a, armeabi-v7a and x86_64
  // with cargo-ndk: a build check, no emulator.
  "kotlin-android": Object.freeze([
    command("Kotlin Android AAR build", "bash", ["dev/scripts/test-kotlin-android.sh"]),
  ]),
  // A minified app of that AAR (x86_64) on an emulator, against a Jazz server
  // and the test relay. Needs /dev/kvm.
  "kotlin-android-emulator": Object.freeze([
    command("Kotlin Android emulator smoke test", "bash", [
      "dev/scripts/test-kotlin-android-emulator.sh",
    ]),
  ]),
  // Whether the merge group changes the jazz-text merge or its corpus: the
  // macOS and Windows corpus jobs run only then (never failing open).
  "text-merge-changes": Object.freeze([
    command("text merge change detection", "node", ["dev/gates/text-merge-changed.mjs"]),
  ]),
  // The text merge must give the same bytes on every platform (E2EE §5.7):
  // jazz-text and its frozen conformance corpus, natively on macOS and on
  // Windows (Linux runs them in rust-workspace).
  "text-merge-corpus-macos": textMergeCorpus,
  "text-merge-corpus-windows": textMergeCorpus,
});

export const focusedCommands = Object.freeze([
  command("format check", "pnpm", ["format:check"]),
  command("invariant registry", "bash", ["dev/gates/invariant-registry.sh"]),
  command("jazz module layers", "node", ["dev/gates/jazz-module-layers.mjs"]),
  command("ignored-test validator self-test", "node", [
    "dev/gates/ignored-tests.mjs",
    "--self-test",
  ]),
  command("core Rust library compile", "cargo", ["check", "-p", "jazz-core", "--lib"]),
  command("jazz-tools typecheck", "pnpm", ["--filter", "jazz-tools", "check"]),
]);

/** The two Rust suites that merge groups split, with their shards in order. */
export const rustSuiteShards = Object.freeze(
  Object.fromEntries(
    ["rust-workspace", "durable-object-limits"].map((name) => [
      name,
      Object.freeze(Array.from({ length: RUST_SHARDS }, (_, i) => `${name}-${i + 1}`)),
    ]),
  ),
);
const rustShardNames = new Set(Object.values(rustSuiteShards).flat());

export function planFor({ mode, partition } = {}) {
  if (partition !== undefined) {
    if (Object.hasOwn(ciPartitionGroups, partition))
      return Object.freeze(ciPartitionGroups[partition].flatMap((name) => ciPartitions[name]));
    const commands = ciPartitions[partition];
    if (!commands) throw new Error(`unknown CI partition: ${partition}`);
    return commands;
  }
  if (mode === "ci-equivalent")
    return Object.freeze(
      Object.entries(ciPartitions)
        // The numbered shards only repeat their suite's unnumbered partition.
        .filter(([name]) => !rustShardNames.has(name))
        .flatMap(([, commands]) => commands),
    );
  if (mode === "focused") return focusedCommands;
  throw new Error(`unknown local CI mode: ${mode}`);
}

export function assertFullWorkspaceCoverage(commands) {
  const workspaceCheck = commands.find(
    ({ executable, args }) =>
      executable === "cargo" && args[0] === "clippy" && args.includes("--workspace"),
  );
  if (!workspaceCheck)
    throw new Error("CI-equivalent plan omits the workspace target-class check.");
  const lintArgs = workspaceCheck.args.slice(workspaceCheck.args.indexOf("--") + 1);
  if (!workspaceCheck.args.includes("--") || lintArgs.join(" ") !== "-D warnings")
    throw new Error("CI-equivalent workspace check must deny every Clippy warning.");
  for (const target of RUST_WORKSPACE_TARGETS)
    if (!workspaceCheck.args.includes(target))
      throw new Error(`CI-equivalent workspace check omits required target class ${target}.`);
  const featureIndex = workspaceCheck.args.indexOf("--features");
  if (featureIndex < 0 || workspaceCheck.args[featureIndex + 1] !== RUST_CI_FEATURES)
    throw new Error("CI-equivalent workspace check omits the required CI feature selection.");
}

const producerLabels = new Set([
  "native correctness-artifact producer",
  "native correctness-artifact producer and Durable Object host",
]);

export function assertArtifactBoundary(commands) {
  const artifacts = commands.find(({ label }) => producerLabels.has(label));
  const suites = commands.find(({ label }) => label === "TypeScript consumers");
  if (!artifacts || !suites)
    throw new Error("CI-equivalent TypeScript plan omits artifacts or test suites.");
  if (commands.indexOf(artifacts) > commands.indexOf(suites))
    throw new Error("CI-equivalent TypeScript plan runs tests before correctness artifacts.");
}

export function assertReactNativeBridgeBoundary(commands) {
  const producer = commands.find(
    ({ label }) => label === "React Native bridge correctness-artifact producer",
  );
  const toolsBuild = commands.find(
    ({ label }) => label === "admitted Jazz Tools build for React Native",
  );
  const tests = commands.find(({ label }) => label === "React Native bridge tests");
  if (!producer || !toolsBuild || !tests)
    throw new Error("CI-equivalent React Native plan omits its bridge producer, build, or tests.");
  for (const item of [producer, toolsBuild, tests]) {
    if (item.env?.JAZZ_RN_TEST_BRIDGE !== "1")
      throw new Error(
        `CI-equivalent React Native plan omits JAZZ_RN_TEST_BRIDGE for ${item.label}.`,
      );
  }
  if (commands.indexOf(producer) > commands.indexOf(toolsBuild))
    throw new Error("CI-equivalent React Native plan builds Jazz Tools before bridge artifacts.");
  if (commands.indexOf(toolsBuild) > commands.indexOf(tests))
    throw new Error(
      "CI-equivalent React Native plan runs tests before the admitted Jazz Tools build.",
    );
  if (!tests.args.includes("vitest.react-native.config.ts"))
    throw new Error("CI-equivalent React Native plan omits the React Native Vitest configuration.");
  if (tests.args.includes("--passWithNoTests"))
    throw new Error("CI-equivalent React Native plan permits an empty React Native test run.");
  const configPath = resolve(root, "packages/jazz-tools/vitest.react-native.config.ts");
  if (!existsSync(configPath))
    throw new Error(
      "CI-equivalent React Native plan references a missing React Native Vitest configuration.",
    );
  const config = readFileSync(configPath, "utf8");
  if (!/include:\s*\[\s*["']tests\/react-native\/\*\*\/\*\.test\.\{ts,tsx\}["']\s*\]/.test(config))
    throw new Error(
      "CI-equivalent React Native Vitest configuration does not select React Native tests.",
    );
}

/**
 * Reject ambient Jazz controls before any exact partition begins.  Command
 * local controls are appended only after this check, so callers cannot smuggle
 * an override through a child process environment.
 */
export function exactCiEnvironment(parentEnvironment = process.env) {
  const forbidden = Object.keys(parentEnvironment)
    .filter((name) => name.startsWith("JAZZ_") && !allowedInheritedCiJazzEnv.has(name))
    .sort();
  if (forbidden.length) {
    throw new Error(
      `CI-equivalent gate refuses inherited Jazz control(s): ${forbidden.join(", ")}. ` +
        "Unset them; only JAZZ_TEST_ARTIFACT_LOCK_PATH is inherited from CI setup.",
    );
  }
  return Object.fromEntries(
    Object.entries(parentEnvironment).filter(
      ([name]) => !name.startsWith("JAZZ_") || allowedInheritedCiJazzEnv.has(name),
    ),
  );
}

export function commandEnvironment(baseEnvironment, localEnvironment = {}) {
  return { ...baseEnvironment, ...localEnvironment };
}

export async function runPlan(commands, run = runCommand, baseEnvironment = process.env) {
  for (const item of commands) await run(item, baseEnvironment);
}

export async function runCommand(
  { label, executable, args, env = {}, shadowTally },
  baseEnvironment = process.env,
) {
  if (shadowTally) rmSync(shadowTally, { force: true });
  const started = performance.now();
  console.log(`local-ci: start ${label}: ${[executable, ...args].join(" ")}`);
  const status = await new Promise((resolvePromise, reject) => {
    const child = spawn(executable, args, {
      cwd: root,
      stdio: "inherit",
      env: commandEnvironment(baseEnvironment, env),
    });
    child.once("error", reject);
    child.once("exit", (code, signal) => resolvePromise({ code, signal }));
  });
  const elapsedSeconds = ((performance.now() - started) / 1000).toFixed(1);
  if (status.code !== 0)
    throw new Error(
      `local-ci: ${label} failed with ${status.signal ?? `exit ${status.code ?? 1}`} after ${elapsedSeconds}s`,
    );
  console.log(`local-ci: done ${label} (${elapsedSeconds}s)`);
  if (shadowTally) {
    const checks = shadowChecks(shadowTally);
    // None checked: shadow mode no longer reaches the tests' pools.
    if (checks === 0)
      throw new Error(
        `local-ci: ${label} passed, but read worker shadow mode checked no pooled answers`,
      );
    console.log(
      `local-ci: read worker shadow mode checked ${checks} pooled answers against the store thread`,
    );
  }
}

function usage() {
  console.error(`Usage: node dev/gates/local-ci-equivalent.mjs [--focused | --ci-equivalent | --ci-partition NAME]

Default: --focused (NOT CI-equivalent; targeted iteration only).
--ci-equivalent: all exact command partitions invoked by CI, serialized locally.
--ci-partition: one named CI partition for .github/workflows/ci-suite.yml,
  or "typescript" for every typescript-* partition in order.`);
}

async function main(argv) {
  let mode = "focused";
  let partition;
  if (argv.length === 1 && ["--help", "-h"].includes(argv[0])) {
    usage();
    return;
  } else if (argv.length === 1 && argv[0] === "--focused") mode = "focused";
  else if (argv.length === 1 && argv[0] === "--ci-equivalent") mode = "ci-equivalent";
  else if (argv.length === 2 && argv[0] === "--ci-partition") partition = argv[1];
  else if (argv.length !== 0) {
    usage();
    throw new Error("invalid local CI mode");
  }

  const commands = planFor({ mode, partition });
  const isExactPartition = mode === "ci-equivalent" || partition !== undefined;
  if (isExactPartition) {
    const baseEnvironment = exactCiEnvironment();
    if (mode === "ci-equivalent") {
      assertFullWorkspaceCoverage(commands);
      assertArtifactBoundary(commands);
      for (const name of ciPartitionGroups.typescript)
        assertArtifactBoundary(planFor({ partition: name }));
      assertReactNativeBridgeBoundary(commands);
      console.log("local-ci: CI-equivalent mode; running every CI command partition serially.");
    }
    if (mode === "ci-equivalent" || partition === "react-native")
      assertReactNativeBridgeBoundary(planFor({ partition: "react-native" }));
    await runPlan(commands, runCommand, baseEnvironment);
  } else {
    console.log("local-ci: focused mode only; this is NOT CI-equivalent.");
    await runPlan(commands);
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  main(process.argv.slice(2)).catch((error) => {
    console.error(error.message);
    process.exitCode = 1;
  });
}
