import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { parse } from "yaml";

import {
  ORIGIN,
  renderPnpmWorkspace,
  resolveManifest,
  shardArgs,
  variantEnv,
} from "../../examples-e2e/run.mjs";
import { VARIANTS } from "../../examples-e2e/variants.mjs";

const root = path.resolve(import.meta.dirname, "../../..");
const tarballs = { "jazz-tools": "/t/jazz-tools-1.tgz", "jazz-napi": "/t/jazz-napi-1.tgz" };

test("workspace ranges become the packed tarballs and catalog ranges their versions", () => {
  const manifest = {
    dependencies: { "jazz-tools": "workspace:*", next: "catalog:default", react: "19.2.4" },
    devDependencies: { typescript: "catalog:" },
  };
  const resolved = resolveManifest(manifest, {
    tarballs,
    catalogs: { default: { next: "16.2.11", typescript: "6.0.2" } },
  });
  assert.deepEqual(resolved, {
    dependencies: { "jazz-tools": "file:/t/jazz-tools-1.tgz", next: "16.2.11", react: "19.2.4" },
    devDependencies: { typescript: "6.0.2" },
  });
  assert.equal(manifest.dependencies["jazz-tools"], "workspace:*", "input is not mutated");
});

test("a variant may not depend on an unpublished workspace package or an unknown catalog entry", () => {
  assert.throws(
    () => resolveManifest({ dependencies: { "jazz-internal": "workspace:*" } }, { tarballs }),
    /does not publish/,
  );
  assert.throws(
    () =>
      resolveManifest({ dependencies: { vite: "catalog:default" } }, { tarballs, catalogs: {} }),
    /not in the workspace catalogs/,
  );
});

test("the standalone workspace pins every packed package", () => {
  const yaml = renderPnpmWorkspace(tarballs);
  assert.match(yaml, /^overrides:\n/);
  assert.match(yaml, /"jazz-tools": "file:\/t\/jazz-tools-1\.tgz"/);
  assert.match(yaml, /"jazz-napi": "file:\/t\/jazz-napi-1\.tgz"/);
});

test("the platform packages jazz-napi names are left out, since npm lacks them before a release", () => {
  const yaml = renderPnpmWorkspace(tarballs, ["@garden-co/jazz-napi-darwin-arm64"]);
  assert.match(yaml, /"@garden-co\/jazz-napi-darwin-arm64": "-"/);
});

test("the variant environment never inherits a sync server or app secrets", () => {
  const env = variantEnv(
    { env: { PAYMENT_PROVIDER: "sandbox" } },
    {
      dataPath: "/d",
      baseEnv: {
        PATH: "/bin",
        JAZZ_SERVER_URL: "https://v2.sync.jazz.tools",
        JAZZ_ADMIN_SECRET: "a",
        BACKEND_SECRET: "b",
        JAZZ_APP_ID: "theirs",
        PUBLIC_JAZZ_SERVER_URL: "https://v2.sync.jazz.tools",
      },
    },
  );
  assert.equal(env.PATH, "/bin");
  assert.equal(env.JAZZ_SERVER_URL, undefined);
  assert.equal(env.JAZZ_ADMIN_SECRET, undefined);
  assert.equal(env.BACKEND_SECRET, undefined);
  assert.notEqual(env.JAZZ_APP_ID, "theirs");
  assert.equal(env.PUBLIC_JAZZ_SERVER_URL, undefined);
  assert.equal(env.NEXT_PUBLIC_APP_ORIGIN, ORIGIN);
  assert.equal(env.APP_ORIGIN, ORIGIN);
  assert.equal(env.JAZZ_DATA_PATH, "/d");
  assert.equal(env.PAYMENT_PROVIDER, "sandbox");
  assert.match(env.BETTER_AUTH_SECRET, /^[0-9a-f]{64}$/);
});

test("the app id is the backend's alone, whatever a variant's public prefix", () => {
  const env = variantEnv({ publicPrefix: "PUBLIC_", env: {} }, { dataPath: "/d", baseEnv: {} });
  assert.match(env.JAZZ_APP_ID, /^[0-9a-f-]{36}$/);
  assert.equal(env.PUBLIC_JAZZ_APP_ID, undefined);
  assert.equal(env.NEXT_PUBLIC_JAZZ_APP_ID, undefined);
  assert.equal(env.PUBLIC_APP_ORIGIN, ORIGIN);
  assert.equal(env.APP_ORIGIN, ORIGIN);
});

test("the workflow matrix lists exactly the registered variants", () => {
  const workflow = fs.readFileSync(path.join(root, ".github/workflows/examples-e2e.yml"), "utf8");
  const matrix = workflow.match(/\n {8}variant:\n((?: {10}- [a-z-]+\n)+)/)?.[1];
  assert.ok(matrix, "examples-e2e.yml has a variant matrix");
  const listed = [...matrix.matchAll(/- ([a-z-]+)/g)].map((m) => m[1]);
  assert.deepEqual(
    listed,
    VARIANTS.map((v) => v.name),
  );
});

const workflowJobs = () =>
  parse(fs.readFileSync(path.join(root, ".github/workflows/examples-e2e.yml"), "utf8")).jobs;

test("a variant split over several jobs runs every part of its suite", () => {
  const { variant, part, exclude, include } = workflowJobs().e2e.strategy.matrix;
  assert.deepEqual(part, ["all"]);
  const parts = Map.groupBy(include, (entry) => entry.variant);
  assert.deepEqual(
    exclude,
    [...parts.keys()].map((name) => ({ variant: name, part: "all" })),
    "exactly the split variants lose their whole run",
  );
  for (const [name, entries] of parts) {
    assert.ok(variant.includes(name), name);
    assert.deepEqual(
      entries.map((entry) => entry.part),
      entries.map((_, index) => `${index + 1}/${entries.length}`),
      name,
    );
  }
});

test("a shard is passed to Playwright, and a malformed one is refused", () => {
  assert.deepEqual(shardArgs(undefined), []);
  assert.deepEqual(shardArgs("2/2"), ["--shard=2/2", "--fully-parallel", "--workers=1"]);
  for (const shard of ["3/2", "0/2", "1", "1/2/3", ""]) assert.throws(() => shardArgs(shard));
});

test("the job that installs without our lockfile has no secrets and no shared caches", () => {
  const job = workflowJobs().e2e;
  assert.equal(job["cache-mode"], "none");
  // Blacksmith's runners come with its own caches.
  assert.equal(job["runs-on"], "ubuntu-24.04");
  assert.deepEqual(job.permissions, { contents: "read" });
  assert.equal(job.environment, undefined);
  assert.doesNotMatch(JSON.stringify(job), /secrets\.|github\.token/);
  const uses = job.steps.flatMap((step) => step.uses ?? []);
  for (const action of uses)
    assert.match(action, /^actions\/(checkout|setup-node|download-artifact|upload-artifact)@/);
  const checkout = job.steps.find((step) => step.uses?.startsWith("actions/checkout@"));
  assert.equal(checkout.with["persist-credentials"], false);
});

test("the encrypted BandChat app is registered for production browser tests", () => {
  const bandChat = VARIANTS.find((variant) => variant.name === "band-chat-hono-encrypted");
  assert.equal(bandChat?.dir, "examples/band-chat/apps/react-hono-betterauth-e2ee");
  assert.equal(bandChat.publicPrefix, "VITE_");
});

test("every variant is a standalone project the gate can build, start and drive", () => {
  for (const variant of VARIANTS) {
    const dir = path.join(root, variant.dir);
    const manifest = JSON.parse(fs.readFileSync(path.join(dir, "package.json"), "utf8"));
    for (const script of ["build", "start", "test:e2e"]) {
      assert.ok(manifest.scripts?.[script], `${variant.dir} has a "${script}" script`);
      assert.doesNotMatch(
        manifest.scripts[script],
        /\.\.\//,
        `${variant.dir} "${script}" stays inside the variant`,
      );
    }
    assert.ok(
      manifest.devDependencies?.["@playwright/test"],
      `${variant.dir} depends on @playwright/test`,
    );
    const config = fs.readFileSync(path.join(dir, "playwright.config.ts"), "utf8");
    assert.match(config, /JAZZ_E2E_PROD/, `${variant.dir} Playwright config has a production mode`);
  }
});

test("a run filtered to one variant cannot pass the workflow", () => {
  const workflow = fs.readFileSync(path.join(root, ".github/workflows/examples-e2e.yml"), "utf8");
  const job = workflow.split(/\n  all-variants:\n/)[1];
  assert.ok(job, "examples-e2e.yml has a final all-variants job");
  assert.match(job, /needs: \[prepare, e2e\]/);
  assert.match(job, /always\(\)/, "it runs even when the matrix failed or was skipped");
  assert.match(job, /FILTER: \$\{\{ github\.event_name == 'workflow_dispatch' && inputs\.variant/);
  assert.match(job, /if \[ -n "\$FILTER" \]; then[\s\S]*?exit 1/, "a filtered run fails");
});
