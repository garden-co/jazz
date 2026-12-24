import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { parse } from "yaml";
import { nextVariants } from "../example-builds.mjs";
import { VARIANTS } from "../../examples-e2e/variants.mjs";

test("the example builds cover every Next.js variant the release check tests", () => {
  const names = nextVariants().map(({ name }) => name);
  const described = VARIANTS.filter(({ environment }) => environment.startsWith("Next.js"));
  assert.ok(names.length > 0, "found no Next.js examples");
  for (const { name } of described) assert.ok(names.includes(name), `${name} is not built`);
});

const workflow = readFileSync(
  new URL("../../../.github/workflows/nightly-tests.yml", import.meta.url),
  "utf8",
);

test("the example builds run nightly, or by hand on any branch, and failures are reported", () => {
  const { on, jobs } = parse(workflow);
  assert.ok(on.schedule.length > 0);
  assert.ok("workflow_dispatch" in on);
  const job = jobs["example-builds"];
  assert.equal(job.if, undefined, "a run by hand on a branch must not skip it");
  assert.equal(job.steps.at(-1).run, "node dev/gates/example-builds.mjs");
  assert.ok(jobs.report.needs.includes("example-builds"));
});

test("the fresh installs reach no secrets and no shared caches", () => {
  const { permissions, jobs } = parse(workflow);
  const { container, ...job } = jobs["example-builds"];
  assert.deepEqual(job.permissions ?? permissions, { contents: "read" });
  assert.equal(job.environment, undefined);
  assert.equal(job["cache-mode"], "none");
  // Blacksmith's runners pass tokens for its caches into the job.
  assert.equal(job["runs-on"], "ubuntu-24.04");
  // The container's registry login is the runner's, not the steps'.
  assert.equal(container.credentials.password, "${{ secrets.GITHUB_TOKEN }}");
  assert.doesNotMatch(JSON.stringify(job), /secrets\.|github\.token/);
  const actions = job.steps.filter(({ uses }) => uses);
  assert.equal(actions.length, 1, "only the checkout; the setup actions use shared caches");
  assert.match(actions[0].uses, /^actions\/checkout@/);
  assert.equal(actions[0].with["persist-credentials"], false);
});
