# Jazz

Distributed, local-first relational database. Rust core, TypeScript client
layers, WASM + NAPI + React Native bindings.

## Rules

- **Public repo.** Never commit customer names, schemas, domains, dumps or
  PII. Real customer data lives only in `jazz-private`; fixtures here are
  anonymized.
- **Durable encodings.** Any change to storage or wire bytes names and
  versions the encoding, pins it with byte-level fixtures, and needs a
  compatibility write-up before landing. A serializer's default layout is not
  a contract.
- **No sync bypasses.** Don't add fast paths that skip sync or permissions;
  make the normal path fast.
- **Unsupported over unscalable.** When a shape can't be handled at a cost
  proportional to what it touches, fail with a typed error naming the exact
  pattern ("Reading X is not supported in Y yet"). Never fall back to
  whole-table loads, full scans or other work that grows with unrelated data.
- **Tests.** Read `crates/jazz/TESTING_GUIDELINES.md` before writing a Rust
  test.
- **Existing tests encode decisions.** If one fails because the implementation
  diverged, ask before changing the test.
- **Layer crates.** Test-only hooks in a `crates/jazz/layers/*` crate must be
  gated `#[cfg(any(test, feature = "testing"))]`: `cfg(test)` is false in a
  lower crate while Jazz's own tests run, so the hook silently never fires.
- **CI-equivalent.** Only
  `node dev/gates/local-ci-equivalent.mjs --ci-equivalent` may be described as
  CI-equivalent.
- **Examples and snippets.** Take `db` from the query hook that is already in
  the component (`const { data: todos = [], db } = useAll(...)`; `todos.db` in
  Solid and on a Svelte `QuerySubscription`). Use `useDb()` / `getDb()` only
  where a component has no query.
- **Docs sidebar.** A sidebar entry is either a page link or a folder
  expander, never both: docs folders get no `index.mdx` and no `"index"` in
  `meta.json`. Put an overview in its own page or in the pages that need it.
- **Schema changes.** Edit `schema.ts`, run
  `npx jazz-tools migrations create --name <name>` and resolve every
  `"TODO: …"` it writes, then run `npx jazz-tools generate` and commit
  `schema.ts` and `migrations/` with the files it writes (`jazz.app.json`,
  `jazz.permissions.json` and the bindings). Never edit those by hand. Never delete or move a store (an
  example's, a dev backend's, a test fixture you didn't create) to get past a
  schema error: it means a migration is missing.
- **Backlog.** Follow-ups go in GitHub Issues, not in specs or docs.
- **Changesets.** Name only published packages. Rust-facing notes go under
  `jazz-tools` (the crates ship at its version); private `@jazz/rust` makes
  `changeset version` fail.

## Performance work

- Before a perf trial, read `dev/benchmarks/rejected-experiments.md` and
  search PRs for the same mechanism.
- Don't claim an end-to-end win from a local phase or fewer allocations.
  Compare same-base CodSpeed runs. Adding the `benchmark` label to a PR starts
  one run; later pushes don't. Add it once, after the review. To measure again,
  remove it and add it again.

## Pull requests

Behavior-changing PRs describe before/after behavior, the invariants that
govern it, non-goals, and worked examples for the normal path and the
meaningful edge or failure cases.

CI runs by PR state. Draft PRs run nothing. A ready PR runs only the lint
partition (format, lint, typecheck, workspace check) on its latest push; run
`node dev/gates/local-ci-equivalent.mjs --ci-partition lint` before pushing.
Marking a PR ready puts it in the review and merge queue. A PR is approved by a
GitHub review or by its author's own approval comment once the agent review
passes. The queue merges approved heads together on a `merge-group/<n>` branch,
whose push runs the full suite once (its PR into main runs only lint); on green
it merges each PR in order with its own merge commit. A group runs the Kotlin,
Go, Swift, Blood, React Native and Durable Object suites only when it changes their
own code (`dev/gates/nightly-suites.mjs`); `nightly-tests.yml` runs them all on
main once a night, builds every release package, and posts the result as a
`nightly` commit status. A main push whose tree
equals a commit on a green group's first-parent chain skips the suite, so those
merges don't rerun it. Only the group's tip was tested, so if the queue stops
before merging every PR of a group, it dispatches CI on main. Group pushes run
trusted with repository secrets and write the shared compile cache, so only
admins may push `merge-group/**`, and only approved PRs go into a group. A green full run posts a `full-suite` commit status on
its head and, for a merge group, on each PR head the group merged cleanly;
branch protection requires it on main, so every PR into main (Dependabot,
docs-only and hotfixes included) goes through a merge group, and pushing to a
covered PR voids its coverage. A hotfix goes into a group of its own. Like
`test-rust`, the status trusts repository writers: the workflow that posts it
comes from the ref under test.
PRs into `release` still run the full suite.

Don't start a full CI run on a branch by default: the merge group is the full
test. Start one (dispatch the CI workflow on your branch), once and after the
review, only for:

- changes to CI or build scripts,
- dependency or toolchain updates,
- large changes across the engine and the TypeScript client.

It skips the same suites as a merge group when the branch doesn't change their
code; `gh workflow run ci.yml --ref <branch> -f all-suites=true` runs them all.
It tests the branch as it is, not merged with main, so it never posts
`full-suite`, and it posts a green `test-rust` only if it skipped nothing. At
most two such runs go at a time; the others wait, and a newer run on the same branch cancels the older one.
