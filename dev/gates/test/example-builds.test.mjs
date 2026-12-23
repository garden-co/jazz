import assert from "node:assert/strict";
import test from "node:test";
import { parse } from "yaml";
import { nextVariants, standalone } from "../example-builds.mjs";
import { planFor } from "../local-ci-equivalent.mjs";
import { VARIANTS } from "../../examples-e2e/variants.mjs";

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
  const manifest = JSON.stringify({ name: "example", dependencies: { react: "19.2.4" } });
  const files = standalone(lockfile, manifest, "pnpm@10.14.0");
  const { catalogs, ...rest } = parse(lockfile);
  assert.ok(catalogs);
  assert.deepEqual(parse(files.lockfile), rest);
  assert.deepEqual(JSON.parse(files.manifest), {
    ...JSON.parse(manifest),
    packageManager: "pnpm@10.14.0",
  });
});
