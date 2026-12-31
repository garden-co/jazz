import assert from "node:assert/strict";
import { test } from "node:test";
import { checkProblems, peaks } from "./check.mjs";

const check = { size: 100, server: 80, client: 40 };
const step = (over = {}) => ({
  scale: 100,
  ingest: { chunks: [{ serverPeak: 30 }], serverPeak: 31, probe: { serverPeak: 35 } },
  cold: { serverPeak: 50, serverHwm: 60, clientGrowth: 20 },
  ...over,
});

test("a full measurement under both limits passes", () => {
  assert.deepEqual(peaks(step()), { server: 60, client: 20 });
  assert.deepEqual(checkProblems(check, step(), null), []);
});

test("either side over its limit fails, wherever the server peaked", () => {
  const imported = step({ ingest: { chunks: [{ serverPeak: 81 }], probe: { serverPeak: 1 } } });
  assert.deepEqual(checkProblems(check, imported, null), [{ side: "server", used: 81 }]);
  const edited = step({ ingest: { chunks: [], probe: { serverPeak: 82 } } });
  assert.deepEqual(checkProblems(check, edited, null), [{ side: "server", used: 82 }]);
  const opened = step({ cold: { serverPeak: 1, serverHwm: 83, clientGrowth: 41 } });
  assert.deepEqual(checkProblems(check, opened, null), [
    { side: "server", used: 83 },
    { side: "client", used: 41 },
  ]);
});

test("a timeout fails, although no limit was crossed", () => {
  const error = "writer: seed timed out after 60 s";
  assert.deepEqual(checkProblems(check, step({ scale: 90 }), error), [{ error }]);
});

test("a size that wasn't fully measured fails", () => {
  assert.equal(checkProblems(check, undefined, null)[0].error, "stopped at 0 of 100");
  assert.equal(checkProblems(check, step({ scale: 90 }), null)[0].error, "stopped at 90 of 100");
  assert.equal(checkProblems(check, step({ cold: null }), null).length, 1);
});
