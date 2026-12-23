import assert from "node:assert/strict";
import test from "node:test";

import { githubGet } from "./github-get.mjs";

const dropped = () => {
  throw new TypeError("fetch failed", { cause: new Error("other side closed") });
};
const answer =
  (status, body = {}) =>
  () =>
    new Response(JSON.stringify(body), { status });

function setup(...steps) {
  const calls = [];
  const logs = [];
  const options = {
    repo: "o/r",
    token: "t",
    sleep: async () => {},
    log: (line) => logs.push(line),
    fetchImpl: async (url) => {
      calls.push(url);
      return steps[Math.min(calls.length, steps.length) - 1]();
    },
  };
  return { calls, logs, options };
}

test("tries again after a dropped connection, a rate limit and a server error, and logs each", async () => {
  const { calls, logs, options } = setup(dropped, answer(429), answer(502), answer(200, { id: 7 }));
  assert.deepEqual(await githubGet("actions/runs/7", options), { id: 7 });
  assert.equal(calls.length, 4);
  assert.equal(calls[0], "https://api.github.com/repos/o/r/actions/runs/7");
  assert.equal(logs.length, 3);
  assert.match(logs[0], /other side closed; attempt 1 of 5/);
});

test("fails at once on an answer that trying again cannot change", async () => {
  const { calls, options } = setup(answer(404));
  await assert.rejects(githubGet("x", options), /GET x failed: 404/);
  assert.equal(calls.length, 1);
});

test("gives up after the last attempt with the last problem", async () => {
  const { calls, options } = setup(dropped);
  await assert.rejects(githubGet("x", options), /GET x failed: other side closed/);
  assert.equal(calls.length, 5);
});
