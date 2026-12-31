# Jazz release runbook

Owner: release coordinator. Keep a release-specific checklist with exact commit,
workflow run, package, deployment and acceptance links. Never put credentials in
this document or public receipts.

## 1. Freeze the candidate

- Triage the release milestone. Identify blockers, deferred issues and pending
  approvals; verify each included PR has independent review and passing gates.
- Merge approved changes. Cut the reviewed candidate from `main` into the protected, long-lived `release`
  branch. Confirm Changesets refreshes `changeset-release/release` targeting
  `release`; ordinary development continues on `main`.
- Merge groups skip the suites and package builds that run once a night. The cut
  PR, the `release` branch and `changeset-release/release` run all of them, so a
  release never relies on a merge group's `full-suite` status. Still check the
  `nightly` commit status on `main` first: it names what fails. If the commit to
  cut has none, start one with `gh workflow run nightly-tests.yml --ref main`.
- Audit changesets against the previous release: include important user-visible
  fixes, migrations and compatibility changes, with detailed commit/PR references.
  Keep announcement prose separate from the detailed package changelog.
- Verify the intended version, alpha prerelease state, fixed package group and
  exact internal dependency versions. Do not infer the next version from a PR title.
- Explicitly state wire/storage compatibility, required client/server coordination,
  and treatment of existing rows, pending local writes and caches.
- Classify the release path before scheduling it:
  - a normal release is wire- and storage-compatible and can use a rolling Cloud
    deployment;
  - an intentional alpha wire break may use the coordinated sequence below only
    when old clients fail loudly and safely and users are explicitly told to update;
  - a storage break or a transition that could create corrupt or unrecoverable
    tenants requires a separate, release-specific migration plan.
- Record the candidate SHA. New code invalidates relevant candidate receipts.

## 2. Build and test before the release window

- Run the release PR preview workflow (`preview-jazz-tools-alpha-release.yml`).
  It invokes the actual publisher in dry-run mode. Inspect failed jobs immediately.
- Verify all platform builds and packed-package consumers, including NAPI platforms,
  optimized WASM, CLI binaries, RN Android and iOS payloads and wrapper, source/ABI
  receipts, exact dependency versions and tarball size budgets.
- Ensure RN payload packages are part of the fixed release group and published
  before the wrapper. Verify the exact tarballs that will be uploaded.
- Check that `npm create jazz` from the preview prints the live agent brief
  (https://jazz.tools/quickstart.md). Smoke-test published preview packages as an
  adopter: CLI validation/deployment, local CLI server, authentication, write/read/delete of a
  specific row while another remains, reconnect and persistent reopen.
- Include browser/worker and Android/iOS acceptance appropriate to changed code.
  For storage changes, run the published-version compatibility fixtures. Reuse a
  previous manual device receipt only when the relevant code/artifacts are unchanged.
- Give infra the exact publicly fetchable CLI package/artifact and source SHA.
  Have infra prebuild the server image and report its digest. Do not assume a
  configuration revision proves an image version.
- Have infra install that exact image as the sole available `preview` entry in
  the Jazz Cloud version catalog. This does not change the stable default or any
  existing tenant. Preview creation must be explicit: use the dashboard's hidden
  `?preview=true` flow or send `{"preview": true}` to the unclaimed-app generation
  API. Tenant Manager resolves that request against its own catalog and persists
  the exact preview version, image and `preview` lifecycle on the new app.
- Test fresh Cloud preview tenants end to end with the matching image. Confirm the
  created app reports the expected version and image digest; publish schema and
  permissions; configure authentication if relevant; check authenticated
  CRUD/reconnect/persistent reopen, sleep and wake; and exercise both local and
  cross-region paths. Preview tenants remain permanently pinned and are not
  migrated to stable, so create a new disposable tenant for every new candidate
  and delete it after acceptance. Keep tenant credentials in private files.
- Build docs and Inspector previews. Record exact successful deployment IDs and
  verify routes/assets before planning promotion. Coordinate dashboard separately
  with infra.

## 3. Prepare release notes and rollback

- Create a **draft GitHub Release**, titled `Jazz <version>`, using tag
  `v<version>`. The body contains a concise prose overview and upgrade instructions,
  followed by the detailed per-commit package changelog from the release PR.
- Alpha versions are normal GitHub Releases: `prerelease=false`. Draft status is
  separate; keep the release draft until the publication checks below pass.
- Refresh the draft after final changesets. Do not create a source tag against an
  unfinished candidate. The publisher owns the final immutable source tag.
- Prepare announcement text, infra rollout changes and rollback or roll-forward
  actions in advance. Creation maintenance is not part of a normal release.
- Record what can be rolled back (deployment/default image/docs/dist-tags) and what
  cannot (published immutable npm versions). Coordinate wire compatibility before
  any rollback; never overwrite a published version or silently retarget its tag.

## 4. Coordinated publication

- Obtain the release go-ahead. Confirm infra, package publisher and docs owner are
  ready. Record whether the release is a compatible rolling release or an
  intentional alpha wire break. Do not assume changing the Cloud catalog upgrades
  existing tenants.
- For a normal compatible release, require mixed-version acceptance: the current
  client against the candidate server, the candidate client against the current
  server, and the candidate pair. The candidate must tolerate the mixed server
  versions present during a rolling deployment.
- For an intentional alpha wire break, verify that an old client fails clearly
  without corrupting data, accepting partial writes or entering a destructive
  retry loop. Publish the client and docs immediately before Cloud activation so
  an update is available before existing tenants move. Clearly tell alpha users
  that they must update their clients.
- Merge the approved release PR only when ready. Nothing publishes on the
  merge: publish by dispatching `release-publish.yml` (below) for the merge
  commit. It takes the packages from the Version Packages head's
  `release-artifacts.yml` run, which built the same tree, or from `release`'s own. The old publisher
  (`publish-jazz-tools-alpha.yml`) and its manual legs are retired; the file
  remains only as the release candidate's preview dry run.
- Watch individual jobs and inspect failure logs. Warm caches can shorten the run,
  but do not replace validation or guarantee identical artifacts.
- On partial npm failure, inventory versions already published. Fix credentials or
  packaging, then retry through the publisher's existing-version handling. Never
  republish different bytes under an existing version.
- Verify every expected npm package/version, native payload, dependency and dist-tag
  using registry reads and installation. Since alpha.61 the publishers (trusted
  publishing) publish every v2 package straight to `latest`, so a plain
  `npm install jazz-tools` gets v2 and Classic is `jazz-tools@0`. They can't
  move any other dist-tag: `alpha` has stayed at 2.0.0-alpha.60 and only a
  maintainer's `npm dist-tag add <pkg>@<version> alpha` (or `rm`) changes it. To roll `latest`
  back, run `npm dist-tag add <pkg>@<previous> latest` for each package. Confirm the source tag matches the exact
  released source. Build artifacts alone are not proof of npm publication.
- Promote the verified docs deployment. The publisher stages and promotes the
  Inspector itself; if its Inspector jobs fail, re-run the failed jobs on that
  publisher run first, then follow the manual recovery in
  `packages/inspector/README.md` ("Staging a release on Vercel").
- Treat Cloud activation as two explicit operations: selecting the new catalog
  default for newly created apps, and upgrading existing eligible tenants through
  a controlled fleet rollout. Have infra confirm the exact version and image digest
  in the status API and both regions. Never include legacy or preview tenants in a
  stable fleet rollout.
- The release go-ahead names each activation it covers: the npm publish, the
  catalog default for new apps, the fleet rollout of existing tenants and the
  GitHub Release. If the owner defers one, record that in the release checklist
  with who will do it next.
- Right after npm verification, the release coordinator opens the catalog PR that
  makes the release the default for new apps and asks infra to start the fleet
  rollout. The coordinator owns both until infra reports the tenant counts per
  version; the release is not finished while eligible stable tenants remain on an
  older version without a recorded reason.
- With the fleet rollout, hand infra the smoke probe update: bump `jazz-tools`
  and `jazz-napi` in `kubernetes/tests/v2-sync` (garden-co/infra) to the new
  release, port any API changes the release requires, and redeploy the probe.
  Probes left on an old client stop testing what adopters run.
- Create a new ordinary tenant with the real npm release; validate/deploy schema
  and permissions and run authenticated write/read/update/delete plus
  reconnect/reopen. Delete test tenants. Check existing sync probes and rollout
  health between fleet cohorts with infra.
- Use app-creation maintenance only as an exceptional, explicitly reviewed safety
  measure when an intermediate state could create corrupt, incorrectly configured
  or unrecoverable tenants. A brief, intentional alpha wire mismatch in which old
  clients fail loudly is not by itself a reason for creation maintenance.

## One-approval publish (release-publish.yml, being proven)

`.github/workflows/release-publish.yml` publishes everything (npm, crates,
Go, Swift, Inspector, GitHub release with the Kotlin files) with one run and one
approval of the `publish` environment. It has published every release since
2.0.0-alpha.68; the old per-registry workflows are retired:

```sh
gh workflow run release-publish.yml --ref release \
  -f version=2.0.0-beta.N -f sha=<release merge commit> \
  -f artifacts-run-id=<release-artifacts.yml run> -f mode=dry-run
```

- Start it from `release`, so that its checks match the code it publishes. A fix
  to publishing must be on `release` before the release that needs it; on `main`
  alone it isn't used.
- Always give `artifacts-run-id`, also when only one finished build fits: a
  second one can finish later.

- Before the approval it takes the prebuilt artifacts of a
  `release-artifacts.yml` run on `release` or `changeset-release/*` that
  built the published tree. The Version Packages head and the release commit
  often both have one, and their files differ: once both are done, the run stops
  and lists them, and needs `artifacts-run-id`. It checks them, runs `cargo package` on every crate, embeds and
  tests the Go module, and attaches every asset to the draft release (create
  the draft with its notes first, with `github-release.yml`).
- Every publish leg (npm, crates.io, Go tag, Swift mirror, and Maven while
  Kotlin's channel is `central`)
  waits on `publish` at the same moment: approve them together. Inspector
  stages and promotes after npm; the draft is published as Latest after every
  leg but Swift, and only once npm serves every package but the React Native ones.
- npm lists a version minutes after accepting it. "npm serves every package"
  waits up to 20 min, then fails and names what is missing; the release stays a
  draft. "Re-run failed jobs" waits again, without a new npm approval or upload.
  It doesn't wait for `jazz-rn`, `jazz-rn-android` and `jazz-rn-ios`, which npm can
  list much later: a warning names those still missing. Say so when announcing the
  release, until they can be installed.
  If a package stays missing, see on npmjs.com whether it awaits approval.
  It also fails, at once, if npm's file differs from this run's: the release was
  partly published from another build. Continue with that build (`artifacts-run-id`).
- The Swift leg starts with the others, but pushes its tag only once the public
  release serves the library its package downloads (up to 45 min). If another
  leg fails, the release stays a draft and Swift gives up soon after, with
  nothing pushed.
  If only Swift fails, the release is public without its Swift version until
  the re-run.
- Each leg skips what is already published: after a partial failure, use
  "Re-run failed jobs" (the re-run waits for approval again).
  Give a new run the build the first one took, as `artifacts-run-id`: its
  "Resolve the release and its artifacts" job names it.
- While Maven Central is paused ([Kotlin](#kotlin)), the Maven leg needs no
  approval: it signs the bundle with a throwaway key, checks it and uploads
  nothing. It must still succeed. "Maven Central serves it" is skipped. The
  next point applies only while the channel is `central`.
- `maven-publishing-type` is `AUTOMATIC`: the Maven leg returns once Central
  is PUBLISHING, so the GitHub release goes public without waiting for
  Central's ~11 min of publishing; the "Maven Central serves it" job then
  waits (up to 45 min) for repo1.maven.org to serve both artifacts, and if
  not, fails and adds a warning to the release notes. `USER_MANAGED` leaves it
  validated for Publish in the Portal, as before. `maven-portal-dry-run` (dry run
  only) uploads `USER_MANAGED`, waits for VALIDATED and drops it.
- The run summary opens with the RC gate's verdict (`rc-verdict` of the
  newest release-candidate.yml run on the Version Packages head): every HOLD
  with its owner, to decide before approving. A NO-GO refuses the publish; a
  gate run from before `rc-verdict` is reported as having no verdict.
- The run summary has a timing table for every job.

## 5. Publish the GitHub Release and announcement

- Verify package publication and post-release acceptance are complete, with no
  unresolved compatibility mismatch. Confirm the draft targets the publisher's
  actual `v<version>` tag, not an earlier preview SHA.
- Update the draft with final prose and the final detailed Changesets changelog.
  Publish it with `prerelease=false`; do not use generated commit lists as a
  substitute for the audited changelog. Set latest deliberately for the new normal
  release rather than leaving the benchmark-fixtures release as latest.
- Merge `release` back into `main` with a merge commit (a PR from a branch cut
  from `main`, never squashed), as described under "Release branch lifecycle"
  below. Without it `main` keeps stale package versions, changelogs and
  `.changeset/pre.json`.
- Publish the announcement only with explicit authorization, linking to release
  notes, upgrade instructions and relevant measured benchmarks.
- Close the completed milestone after moving unresolved work to its agreed target.
  Record final package/tag/image/deployment/test links, known limitations and any
  actionable process failures as issues. Monitor early adopter reports.

## Cloud rollback semantics

- A catalog-default rollback affects only tenants created afterward; it does not
  roll back existing tenants.
- Record whether the candidate is binary-downgrade-safe, not merely storage-
  compatible. If the previous server cannot safely read data written by the new
  server, recover by rolling forward to a fixed image.
- Roll existing stable tenants only through the same bounded rollout mechanism used
  for upgrades. Do not change legacy or preview tenants.
- During an intentional alpha wire break, elevated failures from old clients are
  expected until adopters update, but corruption signals, partial writes and
  failures from the candidate client are rollback or roll-forward triggers.

## Current automation boundaries

`changesets-release-pr.yml` creates versions/changelogs and the release PR; it does
not publish. A push to `release` is tested and built once:

- With changesets to release, on the Version Packages head: full CI, Release
  artifacts and the Release candidate dry run. Runs of its older commits are
  cancelled, except those of a merged commit or one with a real candidate.
- With none left (after merging the Version Packages PR), on `release` itself.

If a run doesn't start, the workflow fails, the commit gets a failed
`release-checks` status and publishing refuses it. Then run "Changesets Release
PR" again on `release`.

`release-publish.yml`, dispatched by hand, publishes every registry
and then the GitHub Release (drafted first with `github-release.yml`). Do not
assume a green Changesets action or an existing tag means the packages or the
GitHub Release have been published.

## Rust crates on crates.io

Jazz's Rust crates are versioned in lockstep with the jazz-tools npm package.
`pnpm release:version` runs `dev/scripts/sync-crate-versions.mjs` after
`changeset version`, so the Version Packages PR bumps them together.
`dev/scripts/check-lockstep-versions.mjs` checks npm, the crates and the Go
module's `packages/jazz-go/version.go` (once it exists) in CI's lint partition.
Run it on the Version Packages PR head before merging.

The published crates are exactly the dependency closure of `jazz-app-support`,
`jazz-tools`, `jazz-codegen`, `jazz-ffi` and `jazz-rivet` (`dev/scripts/rust-crates.mjs`).
`node dev/scripts/publish-crates.mjs --list` prints them in publish order:

```
jazz-text  jazz-types
jazz-model  jazz-protocol  jazz-db  jazz-core  jazz-e2ee  jazz-e2ee-client
jazz-native-transport  jazz-app-support
jazz-codegen  jazz-ffi  jazz-otel  jazz-server  jazz-rivet  jazz-tools  jazz-wasm-tracing
```

`jazz-core` is the engine (`crates/jazz`, the package formerly named `jazz`;
`jazz` on crates.io is an unrelated project), and its library is still named `jazz`.
`jazz-tools` is the CLI (`crates/jazz-cli`, formerly package `jazz-cli`), so `cargo install jazz-tools`
installs the `jazz-tools` binary. Every other workspace
crate has `publish = false`, except `jazz-wasm-tracing` (the wasm-tracing
fork jazz-wasm uses), which is published last, at its own version. Published crates resolve
upstream `sqlite-wasm-rs`: the root `[patch.crates-io]` only applies inside
this workspace (and only to wasm builds).

Before publish, `release-artifacts.yml` packages `jazz-rivet` and the Jazz crates it
needs as crates.io will get them (`publish-crates.mjs --package <dir> jazz-rivet`) and
installs it from those files with `cargo install --locked`, offline and outside the
workspace (`dev/scripts/install-packaged-crate.mjs`). Its `release-rivet` artifact holds
the `.crate` files, that `jazz-rivet-linux-x64` and `SHA256SUMS-rivet`, and the adopter
gate runs that binary with the RC backend on Node 24 Bookworm slim. The RC and final
GitHub Releases attach the same binary and its standalone `jazz-rivet-linux-x64.sha256`.

Before the approval, in dry runs and publishes alike, `release-publish.yml`'s
`rivet-image` job builds the Linux x64 Node base image from that binary (checksum and
attestation verified) and smoke-tests it with a real Rivet engine (`smoke.sh`); `ready`
waits for it, so a failure blocks every publish leg. It saves that exact image as the
run's `rivet-image` artifact. After the approval, `rivet-image-publish` loads it, checks
its image ID, and, in publish mode only, pushes `ghcr.io/garden-co/jazz-rivet:<version>`
(never `latest`) and attests it (`gh attestation verify oci://ghcr.io/garden-co/jazz-rivet:<version> --repo garden-co/jazz`).
If that tag already exists, it is left alone and the job warns. After the first push,
set the package visibility to public in GitHub Packages and verify that the image can be
pulled without authentication.

`release-publish.yml` publishes the crates (its `crates` leg, in the `publish`
environment, with the other legs). Before the approval its `crates-verify` job
verifies every package (`cargo package`). After it, the leg checks that every
new crate's bootstrap token is set and that the OIDC exchange works, so a
missing credential stops the run before it is half published, then publishes
each crate in order, fetching a fresh OIDC token right before the first crate
that needs one. A version already on crates.io is skipped, so a failed run can
be re-run. For each crate it asks crates.io whether the crate exists:

- **existing crates** are published with trusted publishing (OIDC);
- **crates that don't exist yet** are published with the `publish`
  environment's `CRATES_IO_BOOTSTRAP_TOKEN` secret.

To check a candidate without publishing, dispatch `release-publish.yml` with
`mode=dry-run`: its crates leg runs `cargo publish --dry-run` for every crate.

### One-time bootstrap (first publish of new crates)

A crate can only get a trusted publisher once it exists on crates.io, so new
crates are published with a short-lived token the first time:

1. **Before the run:** on crates.io, check that `jazz-tools` (it already
   exists) has a GitHub trusted publisher (Settings → Trusted Publishing) for
   repository `garden-co/jazz`, workflow `release-publish.yml`,
   environment `publish`. One may exist since alpha.62; add it if not.
2. **Create the token:** crates.io → Account Settings → API Tokens → New
   Token. Use the scope `publish-new`, an expiry of 1 day, and crate scopes
   for exactly the new crates. Store it as the `CRATES_IO_BOOTSTRAP_TOKEN`
   secret of the `publish` environment (Settings → Environments → publish).
   Don't paste it anywhere else. The new crates are:
   jazz-text, jazz-types, jazz-model,
   jazz-protocol, jazz-db, jazz-core, jazz-native-transport, jazz-app-support,
   jazz-codegen, jazz-ffi, jazz-otel, jazz-server, jazz-rivet.
3. **Publish:** `release-publish.yml`'s crates leg; the summary at the end of
   its log shows which auth each crate used.
   crates.io limits new crates to a burst of 5, then 1 every 10 minutes. On a
   429 the script waits until the time crates.io names and retries, up to
   `CRATES_IO_MAX_WAIT_MINUTES` (default 180), so one run publishes them all.
4. **Afterwards, for every new crate:** add the same trusted publisher
   (`garden-co/jazz`, `release-publish.yml`, environment `publish`). Then
   delete the `CRATES_IO_BOOTSTRAP_TOKEN` secret and revoke the token on
   crates.io. Also add the `garden-co` owners team to each crate (`cargo
   owner --add github:garden-co:<team> <crate>`), so they aren't owned by one
   person only.
5. From then on every crate publishes through OIDC. A crate added to the
   closure later needs steps 2 to 4 for that crate alone. Until then, the
   workflow fails for it with a message naming the missing token.

## Kotlin

`dev/release-publish/kotlin-channel.sh` is the one switch for where Kotlin is
released. It's read from the workflow's commit, so a change to it must be on
`release` before the release it is for.

- **`github-release` (now, from beta.1):** Maven Central is paused
  ([jazz#6020](https://github.com/garden-co/jazz/issues/6020)). Users install
  the release's jar and AAR and declare their dependencies (`setup/kotlin.mdx`).
  No Central upload happens for any version, and `maven-portal-dry-run` is refused.
- **`central`:** the Maven leg gets the `publish` environment, signs with the
  release key and uploads.

`registry-smoke.yml` installs each version from where it was released: up to
beta.0 from Central, later ones from the GitHub release (public URLs, checked
against `SHA256SUMS-languages`; no fallback to a source build).

While installs are from the release's files, each release's Version Packages
review bumps the version in `setup/kotlin.mdx`'s Install section (the two
`VERSION=` lines and the two file names). The upgrade guide keeps its own.
The `publish` environment also accepts `release` as a ref: never dispatch from
it, as its workflow has the switch only once main is merged into it.

To switch, change `publish_to` in that script and give the versions released
in between their own line in its `case`, so their smoke keeps working. Change
`setup/kotlin.mdx`, the upgrade guide and the draft notes with it. Changing
where Kotlin publishes needs Anselm's approval. `release-maven` artifacts expire after
90 days: backfill a paused version before its run's do.

### The Maven repository zip (Kotlin Multiplatform)

Once `packages/jazz-kotlin` is Kotlin Multiplatform, each release also carries
`jazz-kotlin-maven-<version>.zip`, next to the jar and AAR (which are
unchanged). It's a local Maven repository: `tools/jazz/jazz-kotlin/<version>/`
(the root, with the Gradle module metadata that sends Gradle to the right
variant), `tools/jazz/jazz-kotlin-jvm/<version>/` and
`tools/jazz/jazz-kotlin-android/<version>/`, each with its POM, `.module`,
jar or AAR, sources and javadoc jars. Users unzip it and add the directory as a
`maven { url = … }` repository, and then `implementation("tools.jazz:jazz-kotlin:<version>")`
resolves on the JVM and on Android (`setup/kotlin.mdx`).

- Built by `attach-language-artifacts.yml`'s `maven` job (called by
  `release-artifacts.yml`) from the tree `dev/scripts/publish-kotlin.sh <natives> local`
  leaves, zipped reproducibly by `dev/scripts/pack-kotlin-maven-zip.sh`, and
  checked by `dev/scripts/check-kotlin-maven-zip.sh`. That check fails without the root `.module`,
  `jazz-kotlin-jvm` or `jazz-kotlin-android`, or if a sources jar holds a native library.
- Its checksum is in `SHA256SUMS-languages` (never the release's `SHA256SUMS`),
  and it has `release-artifacts.yml`'s build provenance attestation. It holds no
  `.asc` files: the tree is signed with a throwaway key at build time, and the
  release key lives in the `publish` environment, which is only reached after the
  draft already has its assets.
- `release-publish.yml` checks it again and attaches it with the other
  language files. A commit where jazz-kotlin isn't Kotlin Multiplatform yet
  builds no zip, and the release ships without it.

### Maven Central

When the channel is `central`,
`jazz-kotlin` (the JVM jar, with every platform's `libjazz_ffi` inside) and
`jazz-kotlin-android` (the AAR) publish to Maven Central as
`tools.jazz:jazz-kotlin` and `tools.jazz:jazz-kotlin-android`, at jazz-tools'
version (the Gradle builds read it from `packages/jazz-tools/package.json`).
`release-artifacts.yml` builds both (`dev/scripts/publish-kotlin.sh <natives>
local`, from the same natives as the release's `libjazz_ffi` archives), and
`release-publish.yml`'s Maven leg re-signs them with the release key and
uploads them through the Central Portal API (`AUTOMATIC` by default).
`.github/workflows/publish-jazz-kotlin.yml` remains as the pull-request proof
and a manual dry run (`mode=dry-run`); it publishes nothing.

1. A published version can't be replaced or deleted on Central. A failed run
   publishes nothing; drop any deployment it left in the portal.

The artifacts are signed by the release key, RSA 4096, `Jazz Releases
<releases@jazz.tools>`, fingerprint
`A23F 5FC8 350C E279 A2DF  0C99 3682 3E73 6D53 8486`, which expires 2028-11-15.
Its public key is on keyserver.ubuntu.com and keys.openpgp.org; the private
key and passphrase are backed up in AWS Secrets Manager (shared-services,
us-east-2, `jazz/release/maven-signing-key`). Extend the expiry before then and
re-upload the public key; the fingerprint stays.

## Release branch lifecycle and alpha55 migration

`main` remains the development branch and `.changeset/config.json` keeps
`baseBranch: main` for ordinary development comparisons. Only pushes to `release`
update the Changesets version PR. Manual Changesets dispatch must also select
`release`; preview lookup uses the actual invocation ref, never the repository
default branch. Protect `release` against direct updates, deletion and force
pushes; require reviewed PRs and the applicable CI checks.

For the alpha55 transition:

1. Record the candidate SHA, existing version PR #2748 head SHA, expected version
   (verify `alpha.55` in package manifests), and draft release ID/body before
   changing automation. Preserve the old PR/branch until the replacement is verified.
2. Create `release` at the agreed candidate. Land this setup on `main`, then merge
   the setup into `release` through a normal setup PR. Do not merge #2748 or any
   version PR as part of setup. Setup does not change prerelease bookkeeping and
   cannot pass the publisher's exact merged-version-PR gate.
3. Dispatch Changesets on `release` to create `changeset-release/release` targeting
   `release`. Compare its version, consumed changesets and changelog with #2748;
   carry any intentionally edited release prose into the replacement and preserve
   the draft GitHub Release. Close the superseded PR only after this comparison.
4. Build new preview receipts at the replacement's exact head SHA. An old preview
   is reusable only when the publisher proves complete Git tree and package-version
   equality; a workflow-only change still invalidates reuse. Record expected SHA
   and version before approving publication. No production deployment, package
   publication, source tag or release publication belongs to this setup operation.
5. Configure docs staging to build the `release` candidate, and keep automatic
   production-domain assignment disabled for docs and Inspector. The publisher
   stages the Inspector from the tested prebuilt artifact, not from Vercel's Git
   integration. These Vercel settings are
   external to the build-only `docs.yml`. Record deployment IDs and source SHAs.
   Inspector promotion defaults to `release` and requires an explicit exact SHA;
   it must find that SHA's staged deployment, never the newest `main` deployment.

After publishing, merge `release` back to `main` with a merge commit, preserving
ancestry. Include versioned manifests, changelogs, lockfile changes and
`.changeset/pre.json`; keep any new main-only changeset files and do not add their
IDs to the consumed prerelease list. Resolve conflicts by preserving both the
released bookkeeping and unconsumed development work, then rerun the focused
release-cycle test. Do not reset prerelease state, cherry-pick only package
versions, or regenerate versions on main during the backmerge. For the next cut,
merge the selected main revision into `release` through a reviewed PR; repeat
versioning there. The fixture test in `dev/artifacts/release-branch-policy.test.mjs`
executes the installed pinned Changesets CLI across this full cycle.

The Changesets workflow explicitly dispatches CI and preview because PRs created
with `GITHUB_TOKEN` do not automatically trigger PR workflows. It checks the PR
and branch head before and after dispatch. If either moves, rerun Changesets on
`release`; required checks attach to the actual executed commit and cannot satisfy
a different head. Release pushes run the trusted suite with credentialed caches
disabled, retaining ordinary GitHub caches until external branch OIDC trust is
explicitly enabled. Main pushes retain shared-cache writes; trusted same-repository
PRs retain shared-cache reads. This setup requires no external IAM change.
