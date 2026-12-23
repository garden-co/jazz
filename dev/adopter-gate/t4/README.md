# t4: Next.js + Better Auth on `vercel()`, release-candidate gate

An adopter-style regression check for a Jazz release. A Next.js 16 app with Better Auth (tables in Jazz), guests on device accounts, a claims policy (`team = session.claims.team`) and owner-only rows. It runs on `vercel()` with the thin client, and is deployed to one long-lived Vercel eval project whose core and data carry over between releases.

## Layout

- `app64/`: the app as built on published `2.0.0-alpha.64` (schema DSL, `permissions.ts`, one real migration).
- `app67/`: the same app after `npx jazz-tools@2.0.0-alpha.67 upgrade` (files as source), on published `2.0.0-alpha.67`. `vercel()` still has no `region`, on purpose. This is the default starting point.
- `app*/smoke/smoke.mjs`: the smoke test against the deployed URL (see `app67/smoke/README.md`).
- `scripts/`:
  - `run-t4.sh <version> [app67]`: the whole run. It prints PASS/FAIL/FINDING lines and exits 1 if a required step failed.
  - `rc-deps.sh <app> <version>`: downloads the 4 npm tarballs and checks them against `NPM-SHA256SUMS`. Sets `package.json` and pnpm `overrides`, installs, and checks that every jazz entry in the lockfile is on `<version>`. Then runs the shipped `newerVersion` cases (`check-newer.mjs`) against the app's installed `jazz-tools`, whose dependencies resolve as an adopter's do.
  - `no-region-check.sh <app> [port]`: with `vercel()` lacking `region`, `next build` must fail. The script then runs `next dev` and requires `/jazz` to throw the missing-region error, naming `vercel({ blobs: "sqlite", namespace, region: "iad1" })` and the Sandbox regions page.
  - `set-region.sh <app> [region]`: adds `region` to the `vercel({ … })` call.
  - `build.sh <app>`: `jazz-tools generate --check` (or `validate --check` before .66), then `next build`, then sizes (`sizes.py`: first-load JS per route and the shipped wasm, raw and gzip).
  - `deploy.sh <app>`: `vercel deploy --prod` to the eval project.
  - `core-state.sh`: reads the version the production core runs, from the Sandbox's `/tmp/jazz.version`, the Drive's `/data/version` and `/data/bin`, plus its `/health`. Also lists the project's Sandboxes and Drives. Run it after something has woken the core (the smoke test does).
  - `wrong-region-probe.mjs <app> <wrong-region>`: calls the installed release's own `openVercelCore` against the real production core with a wrong region. The real `@vercel/sandbox` is used only for `Sandbox.get({ resume: false })` and for reading `region`/`status`. Every call that could create, resume, start, write or extend anything (`Drive.getOrCreate`, `Sandbox.create`, resume, `runCommand`, `writeFiles`, `extendTimeout`, `stop`, …) is replaced by a stub that throws and is logged. `FAIL_GET_AT=n` makes the n-th `Sandbox.get` throw a transient 503 once. `FAIL_GET_AT=2` exercises the fall-through to `Drive.getOrCreate` found in alpha.68 rc.1 (see jazz#5615).

## Environment

Read by the runner:

| Name                    | What                                                                                                                                                | Secret         | Minimal scope                                                                                                                                                                                                                                                                                                                                                          |
| ----------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- | -------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `VERCEL_TOKEN`          | Vercel access token                                                                                                                                 | yes            | Team `garden-co` only, ideally a token or account limited to the one eval project. Used for: `vercel deploy --prod` to the project; `vercel sandbox ls` / `sandbox drives ls` (read); `vercel sandbox exec` on the project's production core Sandbox to read its version files (this runs commands inside that Sandbox); and the read-only `Sandbox.get` in the probe. |
| `VERCEL_ORG_ID`         | Team id of `garden-co` (read by the Vercel CLI and the probe)                                                                                       | no             | none                                                                                                                                                                                                                                                                                                                                                                   |
| `VERCEL_PROJECT_ID`     | Project id of the eval project (read by the Vercel CLI, the probe, and `core-state.sh` to name the core)                                            | no             | none                                                                                                                                                                                                                                                                                                                                                                   |
| `VERCEL_SCOPE`          | Team slug, `garden-co`                                                                                                                              | no             | none                                                                                                                                                                                                                                                                                                                                                                   |
| `T4_BASE_URL`           | The eval project's production URL, e.g. `https://<project>.vercel.app`                                                                              | no             | none                                                                                                                                                                                                                                                                                                                                                                   |
| `BASELINE_RED_EMAIL`    | Optional. A synthetic red-team user created by an earlier release's run, whose `red-team-63` / `red-private-63` rows the smoke test checks survived | no (synthetic) | that one test account                                                                                                                                                                                                                                                                                                                                                  |
| `BASELINE_RED_PASSWORD` | Optional. That account's password (synthetic; only for this eval app)                                                                               | yes            | that one test account                                                                                                                                                                                                                                                                                                                                                  |
| `T4_RELEASE_BASE`       | Optional. Tarball base URL; default `https://github.com/garden-co/jazz/releases/download/v<version>` (public, no token)                             | no             | none                                                                                                                                                                                                                                                                                                                                                                   |
| `T4_WORK`               | Optional. Scratch dir; default `$RUNNER_TEMP/t4-work`                                                                                               | no             | none                                                                                                                                                                                                                                                                                                                                                                   |

Not read by the runner, but set on the Vercel project itself (Production environment): `BETTER_AUTH_SECRET` (secret) and `BETTER_AUTH_URL` (the production URL). The local `next build` uses a throwaway `BETTER_AUTH_SECRET`.

Playwright needs no secrets. `npx playwright install --with-deps chromium` needs apt on the runner (sudo on GitHub-hosted runners is fine). Fresh smoke users get a random password for each run and use `@example.com` addresses.

## Rules for the eval project

- Deploy only to the eval project.
- Use synthetic data only.
- Delete nothing: the core and its Drive carry the data that later releases are checked against.
- `region` must stay the core's actual region (`iad1`).
- Serialise runs: one core, one production deployment.

## Preview mode (dry-run RCs)

`T4_MODE=preview` (workflow input `t4_mode: preview`) runs the same steps against a Vercel **preview** of the app instead of production. It builds without `--prod` and runs `deploy --prebuilt`, with a per-run `BETTER_AUTH_SECRET`, since the project's auth vars are production-only. The app's preview core is namespace `cli-previews`. The long-lived production core and the production deployment are never touched. With `T4_TEARDOWN=1` (set, approved by Anselm 2026-11-19), each preview run uses its own core, `ci-<run id>`, and t4 deletes, on every exit after the deploy step, exactly what that run created: its preview deployment (matched by the exact URL `vercel deploy` printed; approved by Anselm 2026-11-19 21:34 UTC), then that Sandbox, then that Drive once it has detached. The deployment goes first, since while it is live any request starts the core again. Never anything in production. A dry run has no GitHub release to download the core from, so the preview serves the RC's `@garden-co/jazz-napi-linux-x64-gnu` tarball from its own `public/t4-core/`, passed to `vercel({ coreTarballUrl })` through `T4_CORE_TARBALL`. Without it, dry runs share the `cli-previews` core, which is never deleted. The eval project's previews are public (Vercel Authentication is off, Anselm 2026-11-19). If protection is ever turned back on, set `T4_VERCEL_BYPASS_SECRET` (Protection Bypass for Automation): the smoke and `core-state.sh` send it as `x-vercel-protection-bypass`, and a protected preview without it FAILs.

## Live large-value checks

After the existing deployment test, the release gate runs two large-value checks
against the candidate packages in both production and preview test modes:

- The candidate native core writes chunks to a fresh Vercel Drive using `files()`.
  A second Sandbox mounts that Drive and reads the full value through Jazz.
- A native SQLite core on the CI runner uses `vercelBlob()` with a real private Blob
  store. The check finds an offloaded leaf in SQLite, verifies its object exists,
  reopens the core, and compares the entire value.

Configure `T4_BLOB_READ_WRITE_TOKEN` in the GitHub `adopter-gate-t4` environment
with a read-write token for a dedicated **private** Vercel Blob store. A missing
token fails the live check. Sandbox and Drive creation use the existing T4 Vercel
project credentials. Each run creates its own Drive, Sandboxes, and Blob prefix
and removes them on normal test completion or failure. The long-lived eval
core keeps its current storage configuration.
