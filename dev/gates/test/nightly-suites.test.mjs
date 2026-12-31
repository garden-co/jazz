import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { parse } from "yaml";

import { NIGHTLY_SUITES, decide, suitesFor } from "../nightly-suites.mjs";

const root = path.resolve(import.meta.dirname, "../../..");
const workflow = (name) =>
  parse(fs.readFileSync(path.join(root, ".github/workflows", name), "utf8"));
const all = Object.keys(NIGHTLY_SUITES);
const group = { event: "push", ref: "refs/heads/merge-group/7" };

test("a change runs the nightly suites whose own code it touches", () => {
  for (const [file, suites] of [
    ["packages/jazz-tools/src/index.ts", []],
    ["crates/jazz/layers/db/src/db.rs", []],
    ["docs/content/docs/index.mdx", []],
    ["packages/jazz-go/client.go", ["go"]],
    ["packages/jazz-blood/live.blood", ["blood"]],
    ["packages/jazz-kotlin/build.gradle.kts", ["kotlin"]],
    ["dev/scripts/test-kotlin-android-emulator.sh", ["kotlin"]],
    ["packages/jazz-swift/Sources/Jazz/Jazz.swift", ["bindings"]],
    ["crates/jazz-ffi/src/lib.rs", ["kotlin", "go", "blood", "bindings"]],
    ["packages/jazz-tools/src/react-native/index.ts", ["react-native"]],
    ["crates/jazz-native-relay/src/lib.rs", ["react-native"]],
    ["crates/jazz/layers/db/src/compile/select.rs", ["durable-object-limits"]],
    ["crates/jazz-wasm/src/durable_object.rs", ["durable-object-runtime"]],
    [".github/workflows/ci.yml", all],
    [".github/workflows/ci-suite.yml", all],
    [".github/workflows/nightly-tests.yml", all],
    ["dev/gates/nightly-suites.mjs", all],
    ["Cargo.lock", all],
  ])
    assert.deepEqual(suitesFor(["README.md", file]), suites, file);
});

test("only merge groups, main pushes and branch dispatches skip a nightly suite", () => {
  const unchanged = () => ["README.md"];
  assert.deepEqual(decide(group, unchanged), []);
  const before = "a".repeat(40);
  const main = { event: "push", ref: "refs/heads/main", before };
  let base;
  assert.deepEqual(
    decide(main, (from) => ((base = from), ["README.md"])),
    [],
  );
  assert.equal(base, before, "main is compared with what it was before the push");
  const branch = { event: "workflow_dispatch", ref: "refs/heads/feature/main" };
  assert.deepEqual(
    decide(branch, (from) => ((base = from), ["packages/jazz-go/client.go"])),
    ["go"],
  );
  assert.equal(base, undefined, "a branch is compared with its merge base with main");
  for (const run of [
    { event: "push", ref: "refs/heads/release" },
    { event: "pull_request", ref: "refs/pull/1/merge" },
    { event: "workflow_dispatch", ref: "refs/heads/changeset-release/release" },
    { event: "workflow_dispatch", ref: "refs/heads/main" },
    { event: "workflow_dispatch", ref: "refs/heads/release" },
    { event: "workflow_dispatch", ref: "refs/heads/merge-group/7" },
    { event: "workflow_dispatch", ref: "refs/tags/v2.0.0" },
    { ...branch, all: true },
    { event: "schedule", ref: "refs/heads/main" },
    {},
  ])
    assert.deepEqual(decide(run, unchanged), all, JSON.stringify(run));
});

test("a detection that fails runs every nightly suite", () => {
  const fail = () => {
    throw new Error("no merge base with origin/main");
  };
  assert.deepEqual(decide(group, fail), all);
  for (const before of [undefined, "", "0".repeat(40)])
    assert.deepEqual(
      decide({ event: "push", ref: "refs/heads/main", before }, () => []),
      all,
    );
});

test("the nightly runs what merge groups can skip, or everything on an untested tree", () => {
  const nightly = workflow("nightly-tests.yml").jobs;
  const { scope } = nightly["ci-suite"].with;
  assert.equal(
    scope,
    "${{ needs.already-passed.outputs.covered == 'true' && 'nightly' || 'full' }}",
  );
  const coverage = nightly["already-passed"].steps.find(({ id }) => id === "coverage");
  assert.match(
    coverage.run,
    /^if group="\$\(dev\/ci\/main-push-coverage\.sh "\$\{SHA\}"\)"; then\n/,
  );

  // The operators mean the same in JavaScript, so this runs the real conditions.
  const { jobs } = workflow("ci-suite.yml");
  const runs = (scope, answer) => {
    const needs = {
      changes: answer
        ? { result: "success", outputs: new Proxy({}, { get: () => answer }) }
        : { result: "skipped", outputs: {} },
    };
    return Object.keys(jobs)
      .filter((name) => {
        const condition = jobs[name].if
          .replace(/^\$\{\{|\}\}$/g, "")
          .replaceAll("needs.text-merge-changes", "needs.changes")
          .replace(/outputs\.([a-z-]+)/g, 'outputs["$1"]');
        return new Function("inputs", "needs", "cancelled", "always", `return (${condition});`)(
          { scope },
          needs,
          () => false,
          () => true,
        );
      })
      .sort();
  };
  // Skippable is what a full run leaves out when nothing changed.
  const full = runs("full", "true");
  const unchanged = runs("full", "false");
  const skippable = full.filter((name) => !unchanged.includes(name));
  // These two are decided by text-merge-changed.mjs and are not nightly suites.
  const corpus = ["test-text-merge-corpus-macos", "test-text-merge-corpus-windows"];
  assert.equal(skippable.length, 11);
  assert.deepEqual(
    runs("nightly"),
    skippable.filter((name) => !corpus.includes(name)),
  );
});

test("the suite's detection job hands on every nightly suite's answer", () => {
  const { outputs } = workflow("ci-suite.yml").jobs["text-merge-changes"];
  for (const name of [...all, "skipped"])
    assert.equal(outputs[name], `\${{ steps.nightly.outputs.${name} }}`);
});

test("test-rust accepts a skipped suite only on a detected no-change", () => {
  const step = workflow("ci-suite.yml").jobs["test-rust"].steps[0];
  const run = (over) =>
    spawnSync("bash", ["-e", "-c", step.run], {
      env: {
        PATH: process.env.PATH,
        ...Object.fromEntries(
          Object.keys(step.env).map((name) => [
            name,
            name.endsWith("_CHANGED") ? "true" : "success",
          ]),
        ),
        ...over,
      },
    }).status;
  assert.equal(run({}), 0);
  const skippable = {
    DURABLE_OBJECT_LIMITS_RESULT: "DURABLE_OBJECT_LIMITS_CHANGED",
    JAZZ_FFI_BINDINGS_RESULT: "BINDINGS_CHANGED",
    KOTLIN_RESULT: "KOTLIN_CHANGED",
    KOTLIN_ANDROID_RESULT: "KOTLIN_CHANGED",
    KOTLIN_ANDROID_EMULATOR_RESULT: "KOTLIN_CHANGED",
  };
  for (const [result, changed] of Object.entries(skippable)) {
    assert.equal(run({ [result]: "skipped", [changed]: "false" }), 0, result);
    assert.equal(run({ [result]: "skipped" }), 1, `${result}: changed`);
    assert.equal(run({ [result]: "skipped", [changed]: "" }), 1, `${result}: unknown`);
    for (const bad of ["failure", "cancelled"])
      assert.equal(run({ [result]: bad, [changed]: "false" }), 1, `${result}: ${bad}`);
    assert.equal(
      run({ [result]: "skipped", [changed]: "false", TEXT_MERGE_CHANGES_RESULT: "failure" }),
      1,
      `${result}: detection failed`,
    );
  }
  for (const result of ["WORKSPACE_RESULT", "STORAGE_COMPAT_RESULT", "CRATES_PACKAGE_RESULT"])
    assert.equal(run({ [result]: "skipped" }), 1, result);
});

test("the nightly reports one status naming the failed suites and the commit", async () => {
  const { jobs } = workflow("nightly-tests.yml");
  const { report } = jobs;
  assert.deepEqual(
    [...report.needs].sort(),
    Object.keys(jobs)
      .filter((name) => name !== "report")
      .sort(),
    "every nightly job counts",
  );
  const { script } = report.steps[0].with;
  const AsyncFunction = (async () => {}).constructor;
  const execute = new AsyncFunction("github", "context", "core", "process", script);
  const outcome = async (results, runJobs = []) => {
    const needs = Object.fromEntries(
      report.needs.map((name) => [name, { result: "success", outputs: {} }]),
    );
    for (const [name, value] of Object.entries(results)) Object.assign(needs[name], value);
    const statuses = [];
    const issues = [];
    const listJobsForWorkflowRun = () => {};
    const summary = { addHeading: () => summary, addRaw: () => summary, write: async () => {} };
    await execute(
      {
        paginate: async (method) => (method === listJobsForWorkflowRun ? runJobs : []),
        rest: {
          actions: { listJobsForWorkflowRun },
          repos: { createCommitStatus: async (status) => statuses.push(status) },
          issues: { listForRepo: () => {}, create: async (issue) => issues.push(issue) },
        },
      },
      { serverUrl: "https://x", repo: { owner: "o", repo: "r" }, runId: 1, sha: "abc" },
      { summary },
      { env: { RESULTS: JSON.stringify(needs) } },
    );
    assert.equal(statuses.length, 1);
    assert.equal(statuses[0].context, "nightly");
    assert.equal(statuses[0].sha, "abc");
    assert.ok(statuses[0].description.length <= 140);
    return { ...statuses[0], issues };
  };

  assert.equal((await outcome({})).state, "success");

  const red = await outcome(
    { "ci-suite": { result: "failure" }, "oracle-300": { result: "failure" } },
    [
      { name: "ci-suite / test-go", conclusion: "failure" },
      { name: "ci-suite / lint", conclusion: "success" },
      { name: "ci-suite / test-next-trace", conclusion: "skipped" },
    ],
  );
  assert.equal(red.state, "failure");
  assert.equal(red.description, "Failed: test-go, oracle-300");
  assert.equal(red.issues.length, 2);
  assert.match(red.issues[0].body, /test-go/);

  // Skipped is fine only for a commit whose last nightly was green.
  const skipped = {
    "ci-suite": { result: "skipped" },
    "release-packages": { result: "skipped" },
    "rn-native-artifacts": { result: "skipped" },
  };
  const passed = { "already-passed": { outputs: { passed: "true" } } };
  assert.equal((await outcome({ ...skipped, ...passed })).state, "success");
  assert.equal((await outcome(skipped)).state, "failure");
  assert.equal(
    (await outcome({ ...passed, "oracle-300": { result: "skipped" } })).state,
    "failure",
  );
});

test("no two workflows of one nightly run upload the same artifact", () => {
  // One run holds them all, and a second upload of a name fails.
  const owner = new Map();
  const visit = (file) => {
    for (const [name, job] of Object.entries(workflow(file).jobs)) {
      if (job.uses) visit(path.basename(job.uses));
      for (const { uses, with: w } of job.steps ?? []) {
        if (!uses?.startsWith("actions/upload-artifact@")) continue;
        assert.ok(!owner.has(w.name), `${w.name}: ${owner.get(w.name)} and ${file}:${name}`);
        owner.set(w.name, `${file}:${name}`);
      }
    }
  };
  visit("nightly-tests.yml");
  assert.ok(owner.size > 20);
  const names = [...owner].filter(([name]) => name.startsWith("jazz-ffi-"));
  assert.deepEqual(
    names.map(([, where]) => where),
    ["attach-language-artifacts.yml:build"],
    "attach-language-artifacts.yml downloads jazz-ffi-*",
  );
});
