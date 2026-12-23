import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, existsSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { parse } from "yaml";
import { nextVariants, pnpm, standalone, unlockedPackages } from "../example-builds.mjs";
import { planFor } from "../local-ci-equivalent.mjs";
import { VARIANTS } from "../../examples-e2e/variants.mjs";

const root = fileURLToPath(new URL("../../..", import.meta.url));

test("the example builds cover every Next.js variant the release check tests", () => {
  const names = nextVariants().map(({ name }) => name);
  const described = VARIANTS.filter(({ environment }) => environment.startsWith("Next.js"));
  assert.ok(names.length > 0, "found no Next.js examples");
  for (const { name } of described) assert.ok(names.includes(name), `${name} is not built`);
});

test("CI runs the example builds after the packages they use are built", () => {
  const labels = planFor({ partition: "typescript-examples" }).map(({ label }) => label);
  assert.equal(labels.at(-1), "example production builds");
  assert.ok(labels.indexOf("TypeScript consumers") < labels.length - 1);
});

test("a copied example keeps the locked versions and uses the repo's pnpm", () => {
  const lockfile = [
    "lockfileVersion: '9.0'",
    "catalogs:",
    "  default:",
    "    react: { specifier: 19.2.4, version: 19.2.4 }",
    "importers:",
    "  .:",
    "    dependencies:",
    "      react: { specifier: 19.2.4, version: 19.2.4 }",
    "packages:",
    "  react@19.2.4: { resolution: { integrity: sha512-x } }",
  ].join("\n");
  const manifest = JSON.stringify({
    name: "example",
    dependencies: { react: "19.2.4" },
    pnpm: { onlyBuiltDependencies: ["esbuild"] },
  });
  const files = standalone(lockfile, manifest, "pnpm@10.14.0");
  const { catalogs, ...rest } = parse(lockfile);
  assert.ok(catalogs);
  assert.deepEqual(parse(files.lockfile), rest);
  assert.deepEqual(JSON.parse(files.manifest), {
    ...JSON.parse(manifest),
    packageManager: "pnpm@10.14.0",
    pnpm: { onlyBuiltDependencies: [] },
  });
});

test("the builds see none of the job's credentials", async () => {
  const secrets = [
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "TURBO_TOKEN",
    "TURBO_REMOTE_CACHE_SIGNATURE_KEY",
    "ACTIONS_ID_TOKEN_REQUEST_URL",
    "ACTIONS_ID_TOKEN_REQUEST_TOKEN",
    "GITHUB_ENV",
    "GITHUB_PATH",
    "GITHUB_OUTPUT",
  ];
  const before = { ...process.env };
  try {
    for (const name of secrets) process.env[name] = "dummy-credential";
    const script = "console.log('names=' + JSON.stringify(process.env))";
    const { ok, output } = await pnpm(["exec", "node", "-e", script], { cwd: root });
    assert.ok(ok, output);
    assert.match(output, /"PATH":/);
    assert.doesNotMatch(output, /dummy-credential/);
    for (const name of secrets) assert.ok(!output.includes(`"${name}"`), `${name} is passed on`);
  } finally {
    for (const name of secrets) {
      if (before[name] === undefined) delete process.env[name];
      else process.env[name] = before[name];
    }
  }
});

test("a copied example may hold only packages the repo's lockfile has, with the same hash", () => {
  const entry = (integrity) => ({ resolution: { integrity } });
  const root = { packages: { "a@1.0.0": entry("sha512-a"), "b@1.0.0": entry("sha512-b") } };
  const copied = {
    packages: {
      "a@1.0.0": entry("sha512-a"),
      "b@1.0.0": entry("sha512-other"),
      "c@1.0.0": entry("sha512-c"),
      "jazz-tools@file:packages/jazz-tools": {
        resolution: { directory: "packages/jazz-tools", type: "directory" },
      },
    },
  };
  assert.deepEqual(unlockedPackages(copied, root), ["b@1.0.0", "c@1.0.0"]);
});

test("installing a copied example runs no dependency's install script", async () => {
  const dir = mkdtempSync(join(root, "..", "example-builds-test-"));
  try {
    const dependency = join(dir, "dependency");
    mkdirSync(dependency);
    const marker = join(dir, "script-ran");
    const touch = `node -e "require('fs').writeFileSync('${marker}', '')"`;
    writeFileSync(
      join(dependency, "package.json"),
      JSON.stringify({ name: "dep", version: "1.0.0", scripts: { postinstall: touch } }),
    );
    const { packageManager } = JSON.parse(readFileSync(join(root, "package.json"), "utf8"));
    const install = async (name, allowed) => {
      const app = join(dir, name);
      mkdirSync(app);
      const manifest = {
        name,
        dependencies: { dep: "file:../dependency" },
        pnpm: { onlyBuiltDependencies: ["dep"] },
      };
      const files = standalone("lockfileVersion: '9.0'", JSON.stringify(manifest), packageManager);
      writeFileSync(
        join(app, "package.json"),
        allowed ? JSON.stringify({ ...manifest, packageManager }) : files.manifest,
      );
      const { ok, output } = await pnpm(["install", "--offline", "--no-frozen-lockfile"], {
        cwd: app,
      });
      assert.ok(ok, output);
    };
    await install("copied");
    assert.ok(!existsSync(marker), "the dependency's script ran");
    // The same install does run it when the manifest allows it.
    await install("allowed", true);
    assert.ok(existsSync(marker), "this test can't tell whether scripts run");
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
