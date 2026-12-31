#!/usr/bin/env node
// Which of the suites that otherwise run once a night this tree must run now:
// the `nightly-suite-changes` CI partition. nightly-tests.yml runs them all
// on main every night. A merge group, a push to main or a dispatched run of an
// ordinary branch runs one only when it changes that suite's own code or what
// builds and runs it. Every other full run (release, its pull requests, the
// Version Packages branch, dispatches on main, the nightly itself, and a
// dispatch that asks for all suites) runs all.
//
// Prints and (in GitHub Actions) writes `<suite>=true|false` for each suite,
// and `skipped=<suites>`, to $GITHUB_OUTPUT. It never fails open: if the base
// or the diff can't be determined, every suite runs.

import { appendFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

import { changedFiles } from "./text-merge-changed.mjs";

/** What builds and runs every suite. */
const SHARED = [
  /^Cargo\.(lock|toml)$/,
  /^rust-toolchain\.toml$/,
  /^\.cargo\//,
  /^\.config\/nextest\.toml$/,
  /^pnpm-(lock|workspace)\.yaml$/,
  /^\.github\/actions\//,
  /^\.github\/workflows\/(ci|ci-suite|nightly-tests)\.yml$/,
  /^dev\/ci\//,
  /^dev\/gates\/(local-ci-equivalent|nightly-suites|text-merge-changed)\.mjs$/,
];

/** The library under the Kotlin, Swift, Go and Blood clients, and their codegen. */
const FFI = [
  /^crates\/jazz-(app|codegen|ffi|native-transport)\//,
  /^dev\/gates\/as-of\//,
  /^dev\/gates\/jazz-ffi/,
];

/** Each suite's own paths. */
export const NIGHTLY_SUITES = Object.freeze({
  kotlin: [
    ...FFI,
    /^packages\/jazz-kotlin\//,
    /^examples\/stage-plan\/apps\/kotlin-cli\//,
    /^examples\/docs\/todo-client-kotlin\//,
    /^dev\/kotlin-android-smoke\//,
    /^dev\/scripts\/(test-)?kotlin/,
  ],
  go: [
    ...FFI,
    /^packages\/jazz-go\//,
    /^examples\/stage-plan\/apps\/go-cli\//,
    /^examples\/docs\/todo-client-go\//,
    /^dev\/gates\/go-bindings\.sh$/,
  ],
  blood: [...FFI, /^packages\/jazz-blood\//, /^dev\/gates\/blood-bindings\.sh$/],
  bindings: [
    ...FFI,
    /^Package\.swift$/,
    /^packages\/jazz-swift\//,
    /^examples\/stage-plan\/apps\/swift/,
    /^examples\/docs\/todo-client-swift\//,
    /^dev\/gates\/jazz-swift\.sh$/,
  ],
  "react-native": [
    /^crates\/jazz-(napi|native-relay|native-transport|rn)\//,
    /^packages\/jazz-tools\/(src|tests)\/(native-host|react-native)\//,
    /^packages\/jazz-tools\/vitest\.react-native\.config\.ts$/,
  ],
  // The query compiler, the storage layer and the limits they are held to. SQL
  // written elsewhere in layers/db waits for the nightly.
  "durable-object-limits": [
    /^crates\/jazz\/(layers\/db\/)?Cargo\.toml$/,
    /^crates\/jazz\/layers\/db\/src\/(compile|durable_object_limits|storage)/,
  ],
  "durable-object-runtime": [/^crates\/jazz-wasm\//],
});

const names = Object.keys(NIGHTLY_SUITES);

export function suitesFor(files) {
  const touches = (paths) => files.some((file) => paths.some((path) => path.test(file)));
  return names.filter((name) => touches(SHARED) || touches(NIGHTLY_SUITES[name]));
}

/** Branches whose dispatched runs stand for a release or for main: never partial. */
const ALWAYS_FULL = ["main", "release", "changeset-release/release"];

/** Whether this run may skip a suite that nothing changed. */
function maySkip({ event, ref = "", all }) {
  const branch = ref.match(/^refs\/heads\/(.+)$/)?.[1];
  if (!branch || all) return false;
  const group = branch.startsWith("merge-group/");
  if (event === "push") return group || branch === "main";
  return event === "workflow_dispatch" && !group && !ALWAYS_FULL.includes(branch);
}

/** The suites to run for this GitHub event; `listChanged` takes the diff's base. */
export function decide({ event, ref, before, all }, listChanged = changedFiles) {
  if (!maySkip({ event, ref, all })) return names;
  const main = ref === "refs/heads/main";
  try {
    // main itself has no merge base to diff against: use what it was before.
    if (main && !/^(?!0+$)[0-9a-f]{40}$/.test(before ?? "")) throw new Error("no previous main");
    return suitesFor(listChanged(main ? before : undefined));
  } catch (error) {
    console.error(`nightly-suites: ${error.message}; running every suite to be safe`);
    return names;
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const { ALL_SUITES, GITHUB_EVENT_NAME, GITHUB_REF, GITHUB_OUTPUT, PUSH_BEFORE } = process.env;
  const run = decide({
    event: GITHUB_EVENT_NAME,
    ref: GITHUB_REF,
    before: PUSH_BEFORE,
    all: ALL_SUITES === "true",
  });
  const lines = names.map((name) => `${name}=${run.includes(name)}`);
  lines.push(`skipped=${names.filter((name) => !run.includes(name)).join(", ")}`);
  console.log(lines.map((line) => `nightly-suites: ${line}`).join("\n"));
  if (GITHUB_OUTPUT) appendFileSync(GITHUB_OUTPUT, `${lines.join("\n")}\n`);
}
