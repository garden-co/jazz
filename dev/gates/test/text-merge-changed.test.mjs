import assert from "node:assert/strict";
import test from "node:test";

import { decide, touchesTextMerge } from "../text-merge-changed.mjs";

test("the text merge corpus runs for changes to the merge, its corpus or what runs them", () => {
  for (const file of [
    "crates/jazz-text/src/merge.rs",
    "crates/jazz-text/fixtures/text_merge_vectors_v1.json",
    "crates/jazz-text/conformance/src/lib.rs",
    "rust-toolchain.toml",
    "Cargo.lock",
    "Cargo.toml",
    ".cargo/config.toml",
    ".gitattributes",
    ".github/actions/setup-build/action.yml",
    ".github/workflows/ci-suite.yml",
    "dev/gates/text-merge-changed.mjs",
    "dev/gates/local-ci-equivalent.mjs",
  ])
    assert.equal(touchesTextMerge(["docs/README.md", file]), true, file);
  for (const files of [
    [],
    ["docs/README.md"],
    ["crates/jazz/layers/db/src/db.rs", "packages/jazz-tools/src/index.ts"],
    ["crates/jazz-textual/src/lib.rs"],
  ])
    assert.equal(touchesTextMerge(files), false, files.join(", "));
});

test("a change detection that fails runs the corpus, never skips it", () => {
  assert.equal(
    decide(() => {
      throw new Error("no merge base with origin/main");
    }),
    true,
  );
  assert.equal(
    decide(() => ["docs/README.md"]),
    false,
  );
});
