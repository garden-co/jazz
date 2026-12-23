import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import os from "node:os";
import { spawnSync } from "node:child_process";
import test from "node:test";
import { isDeepStrictEqual } from "node:util";
import { parse } from "yaml";
import {
  RUST_CI_FEATURES,
  RUST_WORKSPACE_TARGETS,
  ALLOWED_INHERITED_CI_JAZZ_ENV,
  assertArtifactBoundary,
  assertFullWorkspaceCoverage,
  assertReactNativeBridgeBoundary,
  ciPartitionJobs,
  RUST_SHARDS,
  rustSuiteShards,
  ciPartitions,
  commandEnvironment,
  exactCiEnvironment,
  planFor,
  runCommand,
  runPlan,
  SHADOW_TALLY,
  shadowChecks,
} from "../local-ci-equivalent.mjs";

const root = path.resolve(import.meta.dirname, "../../..");
const workflow = fs.readFileSync(path.join(root, ".github/workflows/ci-suite.yml"), "utf8");
const workflowModel = parse(workflow);

const partitionCommand = (partition) =>
  `node dev/gates/local-ci-equivalent.mjs --ci-partition ${partition}`;
const trustedSccacheCondition =
  "inputs.trusted-cache && (inputs.sccache-write && vars.SCCACHE_TRUSTED_WRITER_AWS_ROLE_ARN != '' || !inputs.sccache-write && vars.SCCACHE_PR_READER_AWS_ROLE_ARN != '')";
const trustedTurboCondition = "inputs.trusted-cache && inputs.sccache-write";
const sccacheExportStep = Object.freeze({
  name: "Export trusted sccache configuration",
  if: trustedSccacheCondition,
  env: {
    CACHE_BUCKET: "${{ vars.SCCACHE_BUCKET }}",
    CACHE_REGION: "${{ vars.SCCACHE_REGION }}",
  },
  run:
    [
      'echo "SCCACHE_BUCKET=${CACHE_BUCKET}" >> "${GITHUB_ENV}"',
      'echo "SCCACHE_REGION=${CACHE_REGION}" >> "${GITHUB_ENV}"',
      'echo "SCCACHE_S3_USE_SSL=true" >> "${GITHUB_ENV}"',
      'echo "SCCACHE_S3_KEY_PREFIX=jazz-ci/v1/production/blacksmith-v1" >> "${GITHUB_ENV}"',
    ].join("\n") + "\n",
});
const turboExportStep = Object.freeze({
  name: "Export trusted Turbo cache signing key",
  if: trustedTurboCondition,
  env: {
    CACHE_SIGNATURE_KEY: "${{ secrets.TURBO_REMOTE_CACHE_SIGNATURE_KEY }}",
  },
  run: 'echo "TURBO_REMOTE_CACHE_SIGNATURE_KEY=${CACHE_SIGNATURE_KEY}" >> "${GITHUB_ENV}"',
});
const sccacheStatsStep = Object.freeze({
  name: "Report sccache statistics",
  if: "always()",
  run: "sccache --show-stats",
});

function isExactStep(actual, expected) {
  return (
    Object.keys(actual).length === Object.keys(expected).length &&
    Object.keys(expected).every(
      (key) => Object.hasOwn(actual, key) && isDeepStrictEqual(actual[key], expected[key]),
    )
  );
}

const isKnownAdminStep = (step) =>
  isExactStep(step, sccacheExportStep) ||
  isExactStep(step, turboExportStep) ||
  isExactStep(step, sccacheStatsStep);

/** The two partition lists the suite's split-rust input picks from, if `matrix` is that choice. */
function rustLayouts(matrix) {
  const lists =
    typeof matrix === "string" &&
    matrix.match(
      /^\$\{\{ fromJSON\(inputs\.split-rust && '(\[[^']*\])' \|\| '(\[[^']*\])'\) \}\}$/,
    );
  return lists ? { split: JSON.parse(lists[1]), whole: JSON.parse(lists[2]) } : undefined;
}

// A job with a `partition` matrix (test-ts) runs its run steps once per
// matrix value; expand them so each value counts as its own invocation. The
// matrix may hold nothing but that list, so no include/exclude entry can add
// an unchecked command.
function runStepsOf(jobName, job) {
  const steps = (job.steps ?? []).filter(({ run }) => typeof run === "string");
  const matrix = job.strategy?.matrix;
  if (matrix === undefined) return steps;
  assert.deepEqual(
    Object.keys(matrix),
    ["partition"],
    `${jobName}'s matrix may only list partitions`,
  );
  // A split Rust suite's matrix holds both of its layouts; count each partition of either.
  const layouts = rustLayouts(matrix.partition);
  const partitions = layouts ? [...layouts.whole, ...layouts.split] : matrix.partition;
  assert.ok(Array.isArray(partitions), `${jobName}'s partition matrix must be a list`);
  assert.equal(new Set(partitions).size, partitions.length, `${jobName} lists a partition twice`);
  return partitions.flatMap((value) =>
    steps.map((step) => ({
      ...step,
      run: step.run.replaceAll("${{ matrix.partition }}", value),
    })),
  );
}

function assertCiSuiteUsesOnlySharedCorrectnessPartitions(model) {
  const expectedJobs = new Set(Object.values(ciPartitionJobs));
  // A job may host several partitions (storage-compat also runs the
  // differential oracle against the jazz build it just made); every run step must still
  // be one of that job's shared partition commands, each invoked exactly once.
  const jobCommands = new Map();
  for (const [partition, jobName] of Object.entries(ciPartitionJobs))
    jobCommands.set(jobName, [...(jobCommands.get(jobName) ?? []), partitionCommand(partition)]);
  for (const [partition, jobName] of Object.entries(ciPartitionJobs)) {
    const job = model.jobs?.[jobName];
    assert.ok(job, `CI omits ${jobName} for shared ${partition} partition`);
    const runSteps = runStepsOf(jobName, job);
    const expected = partitionCommand(partition);
    assert.equal(
      runSteps.filter(({ run }) => run === expected).length,
      1,
      `${jobName} must invoke its shared ${partition} partition exactly once`,
    );
    const allowed = jobCommands.get(jobName);
    for (const step of runSteps) {
      if (allowed.includes(step.run) || isKnownAdminStep(step)) continue;
      assert.fail(`${jobName} has an unshared direct run step: ${step.name ?? step.run}`);
    }
  }

  const aggregate = model.jobs?.["test-rust"];
  assert.ok(aggregate, "CI omits the Rust aggregate status job");
  const aggregateRuns = (aggregate.steps ?? []).filter(({ run }) => typeof run === "string");
  assert.deepEqual(
    aggregateRuns.map(({ run }) => run.trim()),
    [
      'test "${WORKSPACE_RESULT}" = success\n' +
        'test "${STORAGE_COMPAT_RESULT}" = success\n' +
        'test "${DURABLE_OBJECT_LIMITS_RESULT}" = success\n' +
        'test "${JAZZ_FFI_BINDINGS_RESULT}" = success\n' +
        'test "${CRATES_PACKAGE_RESULT}" = success\n' +
        'test "${KOTLIN_RESULT}" = success\n' +
        'test "${KOTLIN_ANDROID_RESULT}" = success\n' +
        'test "${KOTLIN_ANDROID_EMULATOR_RESULT}" = success\n' +
        '# The corpus jobs pass, or skip only on a detected "unchanged".\n' +
        'for corpus in "${TEXT_MERGE_CORPUS_MACOS_RESULT}" "${TEXT_MERGE_CORPUS_WINDOWS_RESULT}"; do\n' +
        '  if [ "${corpus}" = success ]; then continue; fi\n' +
        '  if [ "${corpus}" = skipped ] && [ "${TEXT_MERGE_CHANGES_RESULT}" = success ] && [ "${TEXT_MERGE_CHANGED}" = false ]; then continue; fi\n' +
        '  echo "text merge corpus: ${corpus}" >&2\n' +
        "  exit 1\n" +
        "done",
    ],
    "the Rust aggregate may check partition statuses, but must not add a correctness command",
  );

  for (const [jobName, job] of Object.entries(model.jobs ?? {})) {
    if (expectedJobs.has(jobName) || jobName === "test-rust") continue;
    const runSteps = (job.steps ?? []).filter(({ run }) => typeof run === "string");
    assert.equal(runSteps.length, 0, `${jobName} bypasses the shared CI partition source of truth`);
  }
}

test("CI invokes only shared partitions and rejects a direct correctness bypass", () => {
  assert.deepEqual(Object.keys(ciPartitionJobs).sort(), Object.keys(ciPartitions).sort());
  assert.doesNotThrow(() => assertCiSuiteUsesOnlySharedCorrectnessPartitions(workflowModel));

  const planted = structuredClone(workflowModel);
  planted.jobs.lint.steps.push({
    name: "quiet bypass",
    run: "cargo test -p jazz",
  });
  assert.throws(
    () => assertCiSuiteUsesOnlySharedCorrectnessPartitions(planted),
    /unshared direct run step: quiet bypass/,
  );

  const sccacheExploit = structuredClone(workflowModel);
  sccacheExploit.jobs.lint.steps.find(({ name }) => name === sccacheExportStep.name).run =
    'echo "SCCACHE_PROBE=$(cargo test -p jazz)" >> "${GITHUB_ENV}"';
  assert.throws(
    () => assertCiSuiteUsesOnlySharedCorrectnessPartitions(sccacheExploit),
    /unshared direct run step: Export trusted sccache configuration/,
  );

  const turboExploit = structuredClone(workflowModel);
  turboExploit.jobs["test-ts"].steps.find(({ name }) => name === turboExportStep.name).run =
    'echo "TURBO_REMOTE_CACHE_SIGNATURE_KEY=$(cargo test -p jazz)" >> "${GITHUB_ENV}"';
  assert.throws(
    () => assertCiSuiteUsesOnlySharedCorrectnessPartitions(turboExploit),
    /unshared direct run step: Export trusted Turbo cache signing key/,
  );

  const statsShellExploit = structuredClone(workflowModel);
  statsShellExploit.jobs.lint.steps.find(({ name }) => name === sccacheStatsStep.name).shell =
    "bash -c 'cargo test -p jazz; bash {0}'";
  assert.throws(
    () => assertCiSuiteUsesOnlySharedCorrectnessPartitions(statsShellExploit),
    /unshared direct run step: Report sccache statistics/,
  );

  const statsRunExploit = structuredClone(workflowModel);
  statsRunExploit.jobs.lint.steps.find(({ name }) => name === sccacheStatsStep.name).run =
    "sccache --show-stats; cargo test -p jazz";
  assert.throws(
    () => assertCiSuiteUsesOnlySharedCorrectnessPartitions(statsRunExploit),
    /unshared direct run step: Report sccache statistics/,
  );

  assert.deepEqual(
    planFor({ mode: "ci-equivalent" }),
    // The numbered shards repeat their suite's own partition.
    Object.entries(ciPartitions)
      .filter(([name]) => !Object.values(rustSuiteShards).flat().includes(name))
      .flatMap(([, commands]) => commands),
    "local CI-equivalent must not quietly replace a CI partition with an approximation",
  );
});

test("crate publication selector tests are a reachable lint partition contract", () => {
  const lint = planFor({ partition: "lint" });
  const selectorTest = lint.find(({ label }) => label === "crate publication selector contract");
  assert.deepEqual(selectorTest, {
    label: "crate publication selector contract",
    executable: "node",
    args: ["--test", "dev/scripts/check-lockstep-versions.test.mjs"],
  });

  const withoutSelectorTest = lint.filter(
    ({ label }) => label !== "crate publication selector contract",
  );
  assert.equal(
    withoutSelectorTest.some(({ args }) =>
      args.includes("dev/scripts/check-lockstep-versions.test.mjs"),
    ),
    false,
    "a removed selector test would leave the lint CI partition without its publish admission receipt",
  );
});

test("CI lint runs the published API crates' rustdoc with warnings denied, jazz-core alone, and jazz-app-support's endpoint", () => {
  const lint = planFor({ partition: "lint" });
  const rustdoc = lint.filter(
    ({ executable, args }) => executable === "cargo" && args[0] === "doc",
  );
  assert.deepEqual(rustdoc, [
    {
      label: "Rust API rustdoc",
      executable: "cargo",
      args: [
        "doc",
        "--no-deps",
        "-p",
        "jazz-app-support",
        "-p",
        "jazz-codegen",
        "-p",
        "jazz-ffi",
        "-p",
        "jazz-native-transport",
        "-p",
        "jazz-core",
        "-p",
        "jazz-server",
      ],
      env: { RUSTDOCFLAGS: "-D warnings" },
    },
    {
      label: "jazz-core rustdoc",
      executable: "cargo",
      args: ["doc", "--no-deps", "-p", "jazz-core"],
      env: { RUSTDOCFLAGS: "-D warnings" },
    },
    {
      label: "jazz-app-support rustdoc (unstable-endpoint)",
      executable: "cargo",
      args: ["doc", "-p", "jazz-app-support", "--no-deps", "--features", "unstable-endpoint"],
      env: { RUSTDOCFLAGS: "-D warnings" },
    },
  ]);
});

test("focused mode is explicitly smaller and cannot be mistaken for CI-equivalent", () => {
  const focused = planFor({ mode: "focused" });
  const complete = planFor({ mode: "ci-equivalent" });
  assert.ok(focused.length < complete.length);
  assert.notDeepEqual(focused, complete);
  assert.throws(() => planFor({ mode: "everything" }), /unknown local CI mode/);
  assert.throws(() => planFor({ partition: "made-up" }), /unknown CI partition/);
});

test("CI-equivalent workspace check compiles every target class with the required features", () => {
  const complete = planFor({ mode: "ci-equivalent" });
  assert.doesNotThrow(() => assertFullWorkspaceCoverage(complete));
  for (const omitted of RUST_WORKSPACE_TARGETS) {
    const planted = complete.map((item) =>
      item.label === "all Rust workspace target classes"
        ? { ...item, args: item.args.filter((arg) => arg !== omitted) }
        : item,
    );
    assert.throws(
      () => assertFullWorkspaceCoverage(planted),
      new RegExp(`omits required target class ${omitted.replace("--", "\\-\\-")}`),
      `a ${omitted} compile regression must be caught before calling the gate CI-equivalent`,
    );
  }

  const missingFeature = complete.map((item) =>
    item.label === "all Rust workspace target classes"
      ? { ...item, args: item.args.filter((arg) => arg !== RUST_CI_FEATURES) }
      : item,
  );
  assert.throws(() => assertFullWorkspaceCoverage(missingFeature), /required CI feature selection/);

  // Test, bench and example targets are linted, not only compiled (#5590).
  const warningsAllowed = complete.map((item) =>
    item.label === "all Rust workspace target classes"
      ? { ...item, args: item.args.filter((arg) => arg !== "-D" && arg !== "warnings") }
      : item,
  );
  assert.throws(() => assertFullWorkspaceCoverage(warningsAllowed), /deny every Clippy warning/);
  const checkOnly = complete.map((item) =>
    item.label === "all Rust workspace target classes"
      ? { ...item, args: ["check", ...item.args.slice(1)] }
      : item,
  );
  assert.throws(() => assertFullWorkspaceCoverage(checkOnly), /omits the workspace target-class/);
});

test("CI-equivalent partitions cannot silently substitute their Rust or TypeScript runners", () => {
  const rust = planFor({ partition: "rust-workspace" }).find(
    ({ label }) => label === "workspace Rust tests",
  );
  assert.ok(rust);
  assert.ok(
    rust.args.includes("--require-nextest"),
    "CI-equivalent Rust must fail rather than silently switch to Cargo fallback",
  );

  const typescript = planFor({ partition: "typescript" }).find(
    ({ label }) => label === "TypeScript consumers",
  );
  assert.ok(typescript);
  assert.deepEqual(typescript.env, { JAZZ_REQUIRE_CI_TEST_COMMANDS: "1" });

  const planted = { ...typescript, env: {} };
  assert.notDeepEqual(
    planted.env,
    { JAZZ_REQUIRE_CI_TEST_COMMANDS: "1" },
    "a missing guard would permit inherited suite overrides",
  );
});

/** How each split Rust suite names a shard: its test command's label, and the share in its arguments. */
const rustShares = {
  "rust-workspace": {
    label: "workspace Rust tests",
    share(args) {
      const at = args.indexOf("--shard-index");
      if (at < 0) return [undefined, args];
      assert.equal(args[at + 2], "--shard-count");
      return [`${args[at + 1]}/${args[at + 3]}`, args.toSpliced(at, 4)];
    },
  },
  "durable-object-limits": {
    label: "Durable Object SQLite limits",
    share(args) {
      const at = args.indexOf("--partition");
      if (at < 0) return [undefined, args];
      return [args[at + 1].replace(/^hash:/, ""), args.toSpliced(at, 2)];
    },
  },
};

/** Fail unless a suite's shards together run exactly what its single job runs, each test once. */
function assertSameRustTests(name, partitions) {
  const { label, share } = rustShares[name];
  const split = (partition) => {
    const tests = partition.filter((item) => item.label === label);
    assert.equal(tests.length, 1, `${name} must run "${label}" once per job`);
    const [part, args] = share(tests[0].args);
    return {
      part,
      // Everything but the share: command, arguments, environment and checks.
      tests: { ...tests[0], args },
      others: partition.filter((item) => item !== tests[0]),
    };
  };
  const whole = split(partitions[name]);
  const shards = rustSuiteShards[name].map((shard) => split(partitions[shard]));
  assert.equal(whole.part, undefined, `${name} in one job must run every test`);
  // Shares 1/n to n/n of one selection: Nextest puts each test in one of them.
  assert.deepEqual(
    shards.map(({ part }) => part),
    shards.map((_, i) => `${i + 1}/${shards.length}`),
  );
  for (const { tests } of shards)
    assert.deepEqual(tests, whole.tests, `${name} must select the same tests in both layouts`);
  assert.deepEqual(
    shards.flatMap(({ others }) => others),
    whole.others,
    `${name}'s shards must run its other commands once each`,
  );
}

test("both layouts of a Rust suite run the same tests", () => {
  assert.deepEqual(Object.keys(rustSuiteShards), Object.keys(rustShares));
  for (const [name, shards] of Object.entries(rustSuiteShards)) {
    assert.equal(shards.length, RUST_SHARDS);
    assertSameRustTests(name, ciPartitions);

    // The suite's job runs one layout or the other, each complete.
    const { matrix } = workflowModel.jobs[ciPartitionJobs[name]].strategy;
    assert.deepEqual(rustLayouts(matrix.partition), { split: shards, whole: [name] });

    // It catches a command or a test selection that only one layout has.
    const extra = { ...ciPartitions[name][0], label: "planted", args: ["planted"] };
    for (const partition of [name, ...shards]) {
      const [tests, ...others] = ciPartitions[partition];
      for (const planted of [
        [tests, ...others, extra],
        [{ ...tests, args: [...tests.args, "--exclude", "jazz-text"] }, ...others],
        [{ ...tests, env: { PLANTED: "1" } }, ...others],
        others,
      ])
        assert.throws(
          () => assertSameRustTests(name, { ...ciPartitions, [partition]: planted }),
          assert.AssertionError,
          `${partition} drifted unnoticed`,
        );
    }
  }
  // Running everything locally runs each suite once, not once per layout.
  const all = planFor({ mode: "ci-equivalent" });
  for (const { label } of Object.values(rustShares))
    assert.equal(all.filter((item) => item.label === label).length, 1);
});

test("Rust partition runs the NAPI and wasm encryption tests", () => {
  const rust = planFor({ partition: "rust-binding-encryption" });
  const napi = rust.find(({ label }) => label === "jazz-napi encryption tests");
  assert.ok(napi);
  assert.equal(napi.executable, "bash");
  assert.match(
    napi.args.join(" "),
    /unset RUSTC_WRAPPER;.*cargo test -p jazz-napi --lib --features rn-test-bridge/,
  );

  const wasm = rust.find(({ label }) => label === "jazz-wasm encryption tests");
  assert.ok(wasm);
  assert.equal(wasm.executable, "bash");
  assert.match(
    wasm.args.join(" "),
    /unset RUSTC_WRAPPER;.*dev\/ci\/wasm-pack-test.sh --node crates\/jazz-wasm/,
  );
});

test("Rust partition runs jazz-e2ee's SLH-DSA vectors on wasm32", () => {
  const rust = planFor({ partition: "rust-binding-encryption" });
  const vectors = rust.find(({ label }) => label === "jazz-e2ee SLH-DSA vectors on wasm32");
  assert.ok(vectors, "the partition must run the SLH-DSA vectors on wasm32");
  assert.equal(vectors.executable, "bash");
  assert.match(
    vectors.args.join(" "),
    /unset RUSTC_WRAPPER;.*dev\/ci\/wasm-cargo-test.sh -p jazz-e2ee --lib --test slh_dsa$/,
  );
  // The runner only runs #[wasm_bindgen_test] functions: each vector must
  // carry it on wasm32, or the command above passes without running it.
  for (const file of [
    "crates/jazz-e2ee/src/primitives/slh_dsa.rs",
    "crates/jazz-e2ee/tests/slh_dsa.rs",
  ]) {
    const source = fs.readFileSync(path.join(root, file), "utf8");
    const tests = source.match(/#\[cfg_attr\(not\(target_arch = "wasm32"\), test\)\]/g) ?? [];
    const wasm =
      source.match(
        /#\[cfg_attr\(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test\)\]/g,
      ) ?? [];
    assert.ok(tests.length > 0, `${file} has SLH-DSA vectors`);
    assert.equal(wasm.length, tests.length, `every vector in ${file} runs on wasm32`);
    assert.doesNotMatch(source, /^\s*#\[test\]/m, `${file} has no native-only test`);
  }
});

test("Rust partition runs jazz-e2ee's X-Wing and composite signature vectors on wasm32", () => {
  const rust = planFor({ partition: "rust-binding-encryption" });
  for (const [label, target] of [
    ["jazz-e2ee X-Wing vectors on wasm32", "xwing"],
    ["jazz-e2ee composite signature vectors on wasm32", "composite_signature"],
  ]) {
    const vectors = rust.find((item) => item.label === label);
    assert.ok(vectors, `the partition must run ${label}`);
    assert.equal(vectors.executable, "bash");
    assert.match(
      vectors.args.join(" "),
      new RegExp(`unset RUSTC_WRAPPER;.*dev/ci/wasm-cargo-test.sh -p jazz-e2ee --test ${target}$`),
    );
    // The runner only runs #[wasm_bindgen_test] functions.
    const source = fs.readFileSync(path.join(root, `crates/jazz-e2ee/tests/${target}.rs`), "utf8");
    const tests = source.match(/#\[cfg_attr\(not\(target_arch = "wasm32"\), test\)\]/g) ?? [];
    const wasm =
      source.match(
        /#\[cfg_attr\(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test\)\]/g,
      ) ?? [];
    assert.ok(tests.length > 0, `${target} has vectors`);
    assert.equal(wasm.length, tests.length, `every test in ${target} runs on wasm32`);
    assert.doesNotMatch(source, /^\s*#\[test\]/m, `${target} has no native-only test`);
  }
});

test("the shared TypeScript runner rejects inherited suite overrides under the CI guard", () => {
  const result = spawnSync("bash", ["dev/gates/run-ts-tests.sh"], {
    cwd: root,
    encoding: "utf8",
    env: {
      ...process.env,
      JAZZ_REQUIRE_CI_TEST_COMMANDS: "1",
      JAZZ_NODE_TEST_COMMAND: "true",
    },
  });
  assert.notEqual(result.status, 0);
  assert.match(result.stderr, /JAZZ_NODE_TEST_COMMAND.*forbidden by the CI-equivalent partition/);
});

test("exact partitions fail closed on ambient Jazz controls and retain only the CI artifact lock", () => {
  assert.deepEqual(ALLOWED_INHERITED_CI_JAZZ_ENV, ["JAZZ_TEST_ARTIFACT_LOCK_PATH"]);
  assert.throws(
    () =>
      exactCiEnvironment({
        PATH: "/bin",
        JAZZ_UPDATE_WIRE_FIXTURES: "1",
        JAZZ_SKIP_BULK_INGEST_ASSERTS: "1",
      }),
    /JAZZ_SKIP_BULK_INGEST_ASSERTS, JAZZ_UPDATE_WIRE_FIXTURES/,
    "fixture rewrites and assertion skips must fail before any partition starts",
  );

  const base = exactCiEnvironment({
    PATH: "/bin",
    JAZZ_TEST_ARTIFACT_LOCK_PATH: "/tmp/jazz-test-artifacts.lock",
  });
  assert.deepEqual(base, {
    PATH: "/bin",
    JAZZ_TEST_ARTIFACT_LOCK_PATH: "/tmp/jazz-test-artifacts.lock",
  });
  assert.deepEqual(commandEnvironment(base, { JAZZ_REQUIRE_CI_TEST_COMMANDS: "1" }), {
    PATH: "/bin",
    JAZZ_TEST_ARTIFACT_LOCK_PATH: "/tmp/jazz-test-artifacts.lock",
    JAZZ_REQUIRE_CI_TEST_COMMANDS: "1",
  });
});

test("planted bench/test/bin/example compile failures are surfaced rather than skipped", async () => {
  const complete = planFor({ mode: "ci-equivalent" });
  for (const [target, failure] of [
    ["--benches", "bench-only compile failure"],
    ["--tests", "test-only compile failure"],
    ["--bins", "bin-only compile failure"],
    ["--examples", "example-only compile failure"],
  ]) {
    const seen = [];
    await assert.rejects(
      () =>
        runPlan(complete, async (item) => {
          seen.push(item.label);
          if (item.label === "all Rust workspace target classes" && item.args.includes(target))
            throw new Error(failure);
        }),
      new RegExp(failure),
      `${target} failure must fail the CI-equivalent gate`,
    );
    assert.ok(seen.includes("all Rust workspace target classes"));
    assert.equal(
      seen.includes("native correctness-artifact producer"),
      false,
      "a target-class compile failure must stop before TS artifacts hide it",
    );
  }
});

test("the generated-artifact boundary fails before Node/browser tests can use stale outputs", async () => {
  const typescript = planFor({ partition: "typescript" });
  assert.doesNotThrow(() => assertArtifactBoundary(typescript));
  const reversed = [...typescript].reverse();
  assert.throws(() => assertArtifactBoundary(reversed), /runs tests before correctness artifacts/);

  const seen = [];
  await assert.rejects(
    () =>
      runPlan(typescript, async (item) => {
        seen.push(item.label);
        if (item.label === "native correctness-artifact producer")
          throw new Error("generated artifact failure");
      }),
    /generated artifact failure/,
  );
  assert.deepEqual(seen, ["native correctness-artifact producer"]);
});

test("React Native is a distinct bridge-enabled CI partition with an admitted build", async () => {
  const reactNative = planFor({ partition: "react-native" });
  assert.doesNotThrow(() => assertReactNativeBridgeBoundary(reactNative));
  assert.deepEqual(
    reactNative.map(({ label }) => label),
    [
      "React Native bridge correctness-artifact producer",
      "admitted Jazz Tools build for React Native",
      "React Native bridge tests",
    ],
  );
  for (const command of reactNative)
    assert.equal(
      command.env?.JAZZ_RN_TEST_BRIDGE,
      "1",
      `${command.label} must enable the RN bridge`,
    );

  const missingTests = reactNative.filter(({ label }) => label !== "React Native bridge tests");
  assert.throws(
    () => assertReactNativeBridgeBoundary(missingTests),
    /omits its bridge producer, build, or tests/,
  );

  const noConfig = reactNative.map((item) =>
    item.label === "React Native bridge tests"
      ? {
          ...item,
          args: item.args.filter((arg) => arg !== "vitest.react-native.config.ts"),
        }
      : item,
  );
  assert.throws(
    () => assertReactNativeBridgeBoundary(noConfig),
    /omits the React Native Vitest configuration/,
  );

  const emptySuccess = reactNative.map((item) =>
    item.label === "React Native bridge tests"
      ? { ...item, args: [...item.args, "--passWithNoTests"] }
      : item,
  );
  assert.throws(
    () => assertReactNativeBridgeBoundary(emptySuccess),
    /permits an empty React Native test run/,
  );

  const seen = [];
  await assert.rejects(
    () =>
      runPlan(reactNative, async (item) => {
        seen.push(item.label);
        if (item.label === "React Native bridge tests")
          throw new Error("planted RN bridge failure");
      }),
    /planted RN bridge failure/,
  );
  assert.deepEqual(
    seen,
    reactNative.map(({ label }) => label),
  );
});

test("a successful native producer remains visible when a TypeScript consumer fails", async () => {
  const typescript = planFor({ partition: "typescript" });
  const seen = [];
  await assert.rejects(
    () =>
      runPlan(typescript, async (item) => {
        seen.push(item.label);
        if (item.label === "TypeScript consumers") throw new Error("planted TS consumer failure");
      }),
    /planted TS consumer failure/,
  );
  assert.deepEqual(seen, [
    "native correctness-artifact producer",
    "preinstalled Chromium",
    "TypeScript consumers",
  ]);
});

test("storage compatibility executes the historical native and browser corpora and propagates failure", async () => {
  // The native corpus stays its own partition; the browser corpus runs in the
  // TypeScript examples partition, which already produced the sealed
  // artifacts it opens.
  assert.deepEqual(
    planFor({ partition: "storage-compat" }).map(({ label }) => label),
    ["native storage compatibility corpus"],
  );
  const partition = planFor({ partition: "typescript-examples" });
  const assertBrowser = (commands) => {
    const browser = commands.find((item) => item.label === "browser storage compatibility corpus");
    assert.ok(browser, "TypeScript partition must execute browser corpus");
    assert.equal(browser.executable, "pnpm");
    assert.deepEqual(browser.args, [
      "--dir",
      "packages/jazz-tools",
      "test:browser:focused",
      "--",
      "tests/browser/indexeddb-jazz-compat.test.ts",
    ]);
  };
  assertBrowser(partition);
  assert.throws(
    () =>
      assertBrowser(
        partition.filter((item) => item.label !== "browser storage compatibility corpus"),
      ),
    /must execute browser corpus/,
  );
  const seen = [];
  await assert.rejects(
    runPlan(partition, async (item) => {
      seen.push(item.label);
      if (item.label === "browser storage compatibility corpus")
        throw new Error("planted browser corpus failure");
    }),
    /planted browser corpus failure/,
  );
  assert.deepEqual(seen, [
    "native correctness-artifact producer",
    "preinstalled Chromium",
    "TypeScript consumers",
    "browser storage compatibility corpus",
  ]);
  assert.equal(workflowModel.jobs["test-storage-compat"]["timeout-minutes"], 30);
});

test("CI lint enforces SPEC issue links and propagates an unlinked question failure", async (t) => {
  const lint = planFor({ partition: "lint" });
  const assertValidator = (commands) => {
    assert.deepEqual(
      commands.filter(({ label }) => label === "SPEC issue links"),
      [
        {
          label: "SPEC issue links",
          executable: "node",
          args: ["dev/gates/spec-open-questions.mjs"],
        },
      ],
      "lint must execute the SPEC issue-link validator exactly once",
    );
  };
  assertValidator(lint);
  assertCiSuiteUsesOnlySharedCorrectnessPartitions(workflowModel);
  assert.throws(
    () => assertValidator(lint.filter(({ label }) => label !== "SPEC issue links")),
    /must execute the SPEC issue-link validator/,
  );

  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "jazz-spec-links-contract-"));
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
  for (const relative of ["dev/gates", "crates/jazz/SPEC"])
    fs.mkdirSync(path.join(directory, relative), { recursive: true });
  fs.copyFileSync(
    path.join(root, "dev/gates/spec-open-questions.mjs"),
    path.join(directory, "dev/gates/spec-open-questions.mjs"),
  );
  const spec = path.join(directory, "crates/jazz/SPEC/fixture.md");
  const executeValidator = async (item) => {
    if (item.label !== "SPEC issue links") return;
    const result = spawnSync(item.executable, item.args, {
      cwd: directory,
      encoding: "utf8",
    });
    if (result.status !== 0) throw new Error(result.stderr);
  };
  fs.writeFileSync(spec, "🔶 [#1](https://github.com/garden-co/jazz/issues/1) — linked.\n");
  await runPlan(lint, executeValidator);
  fs.writeFileSync(spec, "🔶 An unresolved question without an issue.\n");
  await assert.rejects(
    runPlan(lint, executeValidator),
    /unresolved question lacks a GitHub issue link/,
  );
});

test("the workspace Rust tests check read workers against the store thread", () => {
  const rust = planFor({ partition: "rust-workspace" }).find(
    ({ label }) => label === "workspace Rust tests",
  );
  assert.ok(rust);
  // Command-local, so the gate's refusal of inherited JAZZ_* controls holds.
  assert.deepEqual(rust.env, {
    JAZZ_READ_WORKERS: "auto",
    JAZZ_READ_WORKERS_SHADOW: "1",
    JAZZ_READ_WORKERS_SHADOW_TALLY: SHADOW_TALLY,
  });
  assert.equal(rust.shadowTally, SHADOW_TALLY);
  const tally = path.join(fs.mkdtempSync(path.join(os.tmpdir(), "shadow-")), "tally");
  assert.equal(shadowChecks(tally), 0, "no tally yet");
  fs.writeFileSync(tally, "3\n12\n");
  assert.equal(shadowChecks(tally), 15);
  assert.deepEqual(exactCiEnvironment({ PATH: "/bin" }), { PATH: "/bin" });
});

test("a shadow-mode run that checked nothing fails the gate", async () => {
  const tally = path.join(fs.mkdtempSync(path.join(os.tmpdir(), "shadow-")), "tally");
  const writes = (count) => ({
    label: "shadow run",
    executable: "sh",
    args: ["-c", count === null ? "true" : `echo ${count} >> "$JAZZ_READ_WORKERS_SHADOW_TALLY"`],
    env: { JAZZ_READ_WORKERS_SHADOW_TALLY: tally },
    shadowTally: tally,
  });
  await runCommand(writes(4), { PATH: process.env.PATH });
  await assert.rejects(
    runCommand(writes(null), { PATH: process.env.PATH }),
    /checked no pooled answers/,
  );
});
