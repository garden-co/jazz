#!/usr/bin/env node
// Whether this tree changes the jazz-text merge, its conformance corpus or
// what runs them, against its base: the `text-merge-changes` CI partition.
// ci-suite.yml runs the corpus on macOS and Windows only when it does (on
// Linux it always runs, in test-rust-workspace), so an unrelated merge group
// pays for no macOS or Windows runner.
//
// Prints and (in GitHub Actions) writes `merge=true|false` to
// $GITHUB_OUTPUT. It never fails open: if the base or the diff can't be
// determined, the answer is `true` and the corpus runs.

import { execFileSync } from "node:child_process";
import { appendFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

/** The paths whose change can alter the merge's results or the corpus check. */
const TEXT_MERGE_PATHS = Object.freeze([
  /^crates\/jazz-text\//,
  /^rust-toolchain\.toml$/,
  /^Cargo\.lock$/,
  // Profiles and rustflags change the code the corpus checks.
  /^Cargo\.toml$/,
  /^\.cargo\/config\.toml$/,
  /^\.gitattributes$/,
  /^\.github\/actions\/setup-build\//,
  /^\.github\/workflows\/ci-suite\.yml$/,
  /^dev\/gates\/text-merge-changed\.mjs$/,
  /^dev\/gates\/local-ci-equivalent\.mjs$/,
]);

export function touchesTextMerge(files) {
  return files.some((file) => TEXT_MERGE_PATHS.some((path) => path.test(file)));
}

/** The changed files of HEAD against `base`, by default its merge base with origin/main. */
export function changedFiles(base) {
  const git = (...args) => execFileSync("git", args, { encoding: "utf8" }).trim();
  base ??= git("merge-base", "HEAD", "origin/main");
  if (!base) throw new Error("no merge base with origin/main");
  return git("diff", "--name-only", base, "HEAD").split("\n").filter(Boolean);
}

export function decide(listChanged = changedFiles) {
  try {
    return touchesTextMerge(listChanged());
  } catch (error) {
    console.error(`text-merge-changed: ${error.message}; running the corpus to be safe`);
    return true;
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const merge = decide();
  console.log(`text-merge-changed: merge=${merge}`);
  if (process.env.GITHUB_OUTPUT) appendFileSync(process.env.GITHUB_OUTPUT, `merge=${merge}\n`);
}
