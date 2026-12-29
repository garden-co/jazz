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

test("a chain of jobs in one workflow waits for a flexible start at most once", () => {
  for (const [name, jobs] of nightly) {
    const flexible = (id) => String(jobs[id]["runs-on"] ?? "").includes("scheduling");
    const waits = (id) =>
      Number(flexible(id)) + Math.max(0, ...list(jobs[id].needs).map((need) => waits(need)));
    for (const id of Object.keys(jobs)) assert.ok(waits(id) <= 1, `${name}:${id} waits twice`);
  }
});

test("a nightly that waits holds up and cancels no other run", () => {
  for (const name of nightly.keys()) {
    const { concurrency } = workflow(name);
    if (!concurrency) continue;
    assert.match(concurrency.group, /github\.run_id/, `${name}: a group for each nightly`);
    assert.notEqual(concurrency["cancel-in-progress"], true, name);
  }
});
