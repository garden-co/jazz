import assert from "node:assert/strict";
import test from "node:test";
import { nextVariants } from "../example-builds.mjs";
import { planFor } from "../local-ci-equivalent.mjs";
import { VARIANTS } from "../../examples-e2e/variants.mjs";

test("the example builds cover every Next.js variant the release check tests", () => {
  const names = nextVariants().map(({ name }) => name);
  const described = VARIANTS.filter(({ environment }) => environment.startsWith("Next.js"));
  assert.ok(names.length > 0, "found no Next.js examples");
  for (const { name } of described) assert.ok(names.includes(name), `${name} is not built`);
});

test("CI runs the example builds after the packages they install are built", () => {
  const labels = planFor({ partition: "typescript-example-builds" }).map(({ label }) => label);
  assert.equal(labels.at(-1), "example production builds");
  assert.ok(labels.indexOf("TypeScript consumers") < labels.length - 1);
});
