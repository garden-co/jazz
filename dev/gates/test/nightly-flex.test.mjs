import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { parse } from "yaml";

const workflow = (name) =>
  parse(readFileSync(new URL(`../../../.github/workflows/${name}`, import.meta.url), "utf8"));

const FLEX = "${{ github.event_name == 'schedule' && ';scheduling=flex' || '' }}";
const list = (value) => [value ?? []].flat();

/** Every workflow the nightly runs, itself included. */
const nightly = new Map();
(function visit(name) {
  if (nightly.has(name)) return;
  const { jobs } = workflow(name);
  nightly.set(name, jobs);
  for (const { uses } of Object.values(jobs))
    if (uses?.startsWith("./.github/workflows/")) visit(uses.split("/").at(-1));
})("nightly-tests.yml");

// Such a job may start up to 24 hours late (Blacksmith's flex scheduling).
test("only the nightly's own schedule asks for flexible starts", () => {
  let flexible = 0;
  for (const [name, jobs] of nightly)
    for (const [id, job] of Object.entries(jobs)) {
      const label = String(job["runs-on"] ?? "");
      if (!label.includes("scheduling")) continue;
      flexible++;
      assert.ok(label.endsWith(FLEX), `${name}:${id}: ${label}`);
      // On any other event the label is the one without a suffix.
      assert.ok(!label.slice(0, -FLEX.length).includes("scheduling"), `${name}:${id}: ${label}`);
    }
  assert.ok(flexible > 0, "the nightly has flexible jobs");
});

/** The most flexible starts one after another, from a workflow's start to its end. */
function waits(name) {
  const jobs = nightly.get(name);
  const upTo = (id) => {
    const { uses, needs, "runs-on": label } = jobs[id];
    const own = uses ? waits(uses.split("/").at(-1)) : Number(String(label).includes("scheduling"));
    return own + Math.max(0, ...list(needs).map(upTo));
  };
  return Math.max(...Object.keys(jobs).map(upTo));
}

test("the nightly's result waits for at most one flexible start, so at most a day", () => {
  assert.equal(waits("nightly-tests.yml"), 1);
});

test("a nightly that waits holds up and cancels no other run", () => {
  for (const name of nightly.keys()) {
    const { concurrency } = workflow(name);
    if (!concurrency) continue;
    assert.match(concurrency.group, /github\.run_id/, `${name}: a group for each nightly`);
    assert.notEqual(concurrency["cancel-in-progress"], true, name);
  }
});
