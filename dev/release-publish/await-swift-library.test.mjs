import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { parse } from "yaml";
import { awaitLibrary, remoteLibrary } from "./await-swift-library.mjs";

const root = path.resolve(import.meta.dirname, "../..");
const bytes = Buffer.from("xcframework");
const checksum = createHash("sha256").update(bytes).digest("hex");
const url = "https://github.com/garden-co/jazz/releases/download/v1.2.3/JazzFFI.xcframework.zip";
const serve = (...answers) => {
  const calls = [];
  const request = async (asked) => {
    calls.push(asked);
    const answer = answers[Math.min(calls.length, answers.length) - 1];
    if (answer instanceof Error) throw answer;
    return typeof answer === "number"
      ? new Response("Not Found", { status: answer })
      : new Response(answer);
  };
  return { calls, request };
};
const options = (request, ms = 1_000) => ({
  deadline: Date.now() + ms,
  everyMs: 1,
  log: () => {},
  request,
});

test("reads the library from the manifest the mirror publishes", () => {
  const manifest = `name: "jazz_ffiFFI", url: "${url}", checksum: "${checksum}")`;
  assert.deepEqual(remoteLibrary(manifest), { url, checksum });
  assert.throws(() => remoteLibrary("let package = Package()"), /found 0/);
  assert.throws(() => remoteLibrary(manifest + manifest), /found 2/);
});

test("waits through a draft's 404 and a dropped connection", async () => {
  const { calls, request } = serve(404, new Error("socket hang up"), bytes);
  await awaitLibrary({ url, checksum }, options(request));
  assert.deepEqual(calls, [url, url, url]);
});

test("gives up when the release stays a draft", async () => {
  const { request } = serve(404);
  await assert.rejects(
    awaitLibrary({ url, checksum }, options(request, 20)),
    /still isn't public \(HTTP 404\)/,
  );
});

test("another file fails at once: waiting can't fix it", async () => {
  const { calls, request } = serve(Buffer.from("other"), bytes);
  await assert.rejects(awaitLibrary({ url, checksum }, options(request)), /pins/);
  assert.equal(calls.length, 1);
});

test("the Swift tag waits for the public release, which doesn't wait for it", () => {
  const { swift, finalize, timings } = parse(
    fs.readFileSync(path.join(root, ".github/workflows/release-publish.yml"), "utf8"),
  ).jobs;
  // Beside the other legs, so one approval covers it, and no cycle.
  assert.deepEqual(swift.needs, ["resolve", "ready"]);
  assert.ok(!finalize.needs.includes("swift") && !finalize.if.includes("needs.swift"));
  assert.ok(timings.needs.includes("swift"));
  const at = (match) => swift.steps.findIndex(match);
  const wait = at((s) => s.run?.includes("await-swift-library.mjs jazz-swift/Package.swift"));
  const token = at((s) => s.id === "mirror-token");
  const push = at((s) => s.run?.includes("git push origin HEAD:main"));
  assert.ok(wait !== -1 && wait < token && token < push, "wait, then the token, then the push");
  // The wait ends on its own, with an explanation, before the job's limit.
  const minutes = Number(swift.steps[wait].env.WAIT_MINUTES);
  assert.ok(minutes > 0 && minutes + 10 <= swift["timeout-minutes"]);
});
