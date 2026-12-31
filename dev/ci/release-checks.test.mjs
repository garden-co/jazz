import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

import {
  dispatchReleaseChecks,
  supersededRuns,
  VERSION_BRANCH,
} from "./dispatch-release-checks.mjs";
import { pendingChangesets } from "./release-version-pr.mjs";

const sha = (c) => c.repeat(40);
const [RELEASE, OLD, HEAD, NEXT] = ["a", "b", "c", "d"].map(sha);
const GATE = "release-candidate.yml";
const FILES = ["ci.yml", "release-artifacts.yml", GATE];
const run = (id, head_sha, over = {}) => ({
  id,
  head_sha,
  head_branch: VERSION_BRANCH,
  event: "workflow_dispatch",
  status: "in_progress",
  conclusion: null,
  display_title: "Release candidate dry run, changeset-release/release",
  ...over,
});

test("a version pull request follows only from changesets that release something", () => {
  const root = mkdtempSync(join(tmpdir(), "changesets-"));
  mkdirSync(join(root, ".changeset"));
  const write = (file, text) => writeFileSync(join(root, ".changeset", file), text);
  write("README.md", "---\nx: patch\n---\n");
  write("old.md", '---\n"jazz-tools": patch\n---\nReleased\n');
  write("empty.md", "---\n---\nNothing to release\n");
  write("pre.json", JSON.stringify({ mode: "pre", changesets: ["old"] }));
  assert.deepEqual(pendingChangesets(root), []);
  write("new.md", '---\n"jazz-tools": patch\n---\nNew\n');
  assert.deepEqual(pendingChangesets(root), ["new"]);
  write("pre.json", JSON.stringify({ mode: "exit", changesets: ["old"] }));
  assert.deepEqual(pendingChangesets(root), ["new", "old"]);
});

test("a newer commit cancels the older ones' runs, the candidate first", () => {
  const runs = Object.fromEntries(FILES.map((file, i) => [file, [run(i, OLD), run(i + 10, HEAD)]]));
  runs["ci.yml"].push(run(20, OLD, { status: "completed", conclusion: "success" }));
  assert.deepEqual(
    supersededRuns(runs, { head: HEAD, merged: [] }).map((r) => r.id),
    [2, 1, 0],
  );
});

test("nothing of a real release is cancelled", () => {
  const all = Object.fromEntries(FILES.map((file, i) => [file, [run(i, OLD)]]));
  // Merged: about to be published.
  assert.deepEqual(supersededRuns(all, { head: HEAD, merged: [OLD] }), []);
  // A real candidate of the commit is going on: it reads the artifacts.
  const candidate = run(9, OLD, { display_title: "Release candidate v2.0.0-beta.13-rc.1" });
  assert.deepEqual(
    supersededRuns({ ...all, [GATE]: [run(2, OLD), candidate] }, { head: HEAD, merged: [] }),
    [],
  );
  const probe = run(8, OLD, { display_title: "Cloud RC probe only, v2.0.0-beta.13-rc.1" });
  assert.deepEqual(supersededRuns({ [GATE]: [probe] }, { head: HEAD, merged: [] }), []);
  // Runs of other branches, and those a person's push or pull request started.
  const others = [run(6, OLD, { head_branch: "release" }), run(7, OLD, { event: "pull_request" })];
  assert.deepEqual(supersededRuns({ "ci.yml": others }, { head: HEAD, merged: [] }), []);
});

/** GitHub, in memory. A dispatch starts a run on the branch's newest commit. */
function github({
  heads,
  contains = [HEAD, NEXT],
  runs = {},
  pulls = 1,
  broken = [],
  onPost,
} = {}) {
  const log = [];
  const state = { heads: { release: RELEASE, [VERSION_BRANCH]: HEAD, ...heads }, runs, log };
  const api = {
    async get(path) {
      const [route, query] = path.split("?");
      const params = new URLSearchParams(query);
      if (route.startsWith("git/ref/heads/")) {
        const head = state.heads[route.slice("git/ref/heads/".length)];
        return { object: { sha: Array.isArray(head) ? (head[1] ? head.shift() : head[0]) : head } };
      }
      if (route.startsWith("compare/"))
        return { status: contains.includes(route.split("...")[1]) ? "ahead" : "diverged" };
      if (route === "pulls") return params.get("state") === "open" ? Array(pulls).fill({}) : [];
      const file = route.split("/")[2];
      const all = state.runs[file] ?? [];
      const wanted = params.get("head_sha");
      return { workflow_runs: all.filter((r) => !wanted || r.head_sha === wanted) };
    },
    async post(path, body) {
      log.push(path.replace("actions/workflows/", "").replace("/dispatches", ""));
      if (path.endsWith("/dispatches")) {
        const file = path.split("/")[2];
        const head = state.heads[body.ref];
        if (!broken.includes(file)) (state.runs[file] ??= []).push(run(100, head));
      }
      onPost?.(path, state);
    },
  };
  return { api, state, log };
}
const dispatch = (gh, over = {}) =>
  dispatchReleaseChecks({
    api: gh.api,
    owner: "o",
    releaseSha: RELEASE,
    versionPr: true,
    log() {},
    sleep: async () => {},
    tries: 4,
    ...over,
  });

test("the version pull request's newest commit gets all three runs, once", async () => {
  const gh = github();
  assert.equal(await dispatch(gh), HEAD);
  assert.deepEqual(gh.log, FILES);
  assert.equal(await dispatch(gh), HEAD);
  assert.deepEqual(gh.log, FILES, "started again although they are going on");
});

test("a failed, cancelled or probe-only run doesn't count", async () => {
  const done = (conclusion) => run(1, HEAD, { status: "completed", conclusion });
  const runs = {
    "ci.yml": [done("failure")],
    "release-artifacts.yml": [done("cancelled")],
    [GATE]: [run(1, HEAD, { display_title: "Cloud RC probe only, v1" })],
  };
  const gh = github({ runs });
  await dispatch(gh);
  assert.deepEqual(gh.log, FILES);
});

test("a stale answer from GitHub is waited out, not a failure", async () => {
  const gh = github({ heads: { [VERSION_BRANCH]: [OLD, OLD, HEAD] } });
  gh.state.heads = { ...gh.state.heads };
  const heads = gh.state.heads;
  const post = gh.api.post;
  gh.api.post = (path, body) => {
    heads[VERSION_BRANCH] = HEAD;
    return post(path, body);
  };
  assert.equal(await dispatch(gh), HEAD);
  assert.deepEqual(gh.log, FILES);
});

test("a commit pushed meanwhile gets the runs, and the older one's are cancelled", async () => {
  const gh = github({
    onPost: (path, state) => {
      if (path.includes("release-artifacts") && state.heads[VERSION_BRANCH] === HEAD)
        state.heads[VERSION_BRANCH] = NEXT;
    },
  });
  assert.equal(await dispatch(gh), NEXT);
  for (const file of FILES)
    assert.ok(
      gh.state.runs[file].some((r) => r.head_sha === NEXT),
      `${file} on the newest commit`,
    );
  assert.equal(gh.log.filter((entry) => entry.endsWith("/cancel")).length, 2);
});

test("it fails when a run doesn't start, or the pull request isn't there", async () => {
  await assert.rejects(
    dispatch(github({ broken: [GATE] })),
    /release-candidate.yml didn't start on c+/,
  );
  await assert.rejects(dispatch(github({ pulls: 0 })), /no open pull request/);
  await assert.rejects(dispatch(github({ contains: [] })), /doesn't contain a+/);
});

test("a run that can't be cancelled doesn't stop the new ones", async () => {
  const gh = github({ runs: { "ci.yml": [run(1, OLD)] } });
  const post = gh.api.post;
  gh.api.post = async (path, body) => {
    if (path.endsWith("/cancel")) throw new Error("409");
    return post(path, body);
  };
  await dispatch(gh);
  assert.deepEqual(gh.log, FILES);
});

test("without a version pull request, release builds its own artifacts", async () => {
  const gh = github();
  assert.equal(await dispatch(gh, { versionPr: false }), RELEASE);
  assert.deepEqual(gh.log, ["release-artifacts.yml"]);
  const moved = github({ heads: { release: NEXT } });
  assert.equal(await dispatch(moved, { versionPr: false }), NEXT);
  assert.deepEqual(moved.log, [], "the newer push starts its own");
});
