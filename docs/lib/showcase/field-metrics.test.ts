import assert from "node:assert/strict";
import test from "node:test";
import { heroExamples } from "./catalogue.ts";
import { memoryTests } from "./field-metrics.ts";

const heroIds = new Set(heroExamples.map((example) => example.id));

test("memory tests belong to hero examples", () => {
  for (const id of Object.keys(memoryTests.byExample))
    assert.ok(heroIds.has(id), `${id} is not a hero example`);
});

test("the memory tests say when and on what build they were measured", () => {
  assert.match(memoryTests.measured, /^\d{4}-\d{2}-\d{2}$/);
  assert.ok(memoryTests.build, "build");
  assert.ok(memoryTests.method, "method");
});

test("memory tests hold whole amounts in the app's own unit, under the server's limit", () => {
  for (const [id, results] of Object.entries(memoryTests.byExample)) {
    for (const result of results) {
      const label = `${id}: ${result.scenario}`;
      assert.ok(Number.isInteger(result.held) && result.held > 0, label);
      assert.ok(result.unit, label);
      assert.ok(result.serverPeakMiB > 0 && result.serverPeakMiB < 1024, label);
    }
  }
});
