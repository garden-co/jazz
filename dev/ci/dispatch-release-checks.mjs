#!/usr/bin/env node
/**
 * Starts the runs a push to `release` needs, once each, and proves they exist:
 *
 * - VERSION_PR=true: CI, Release artifacts and the Release candidate dry run on
 *   the version pull request's newest commit. Runs of its older commits are
 *   cancelled first.
 * - VERSION_PR=false: Release artifacts on `release` itself (its push already
 *   started CI there).
 *
 * GITHUB_TOKEN's pushes and pull requests start no workflows, so nothing else
 * would start them. If a run can't be started, this fails and leaves a failed
 * `release-checks` status on the commit. Publishing refuses a commit without
 * these runs anyway (dev/scripts/release-test-gate.mjs, resolve-artifacts.sh).
 *
 *   RELEASE_SHA  the pushed `release` commit   REPO  owner/name
 *   GH_TOKEN     actions, statuses: write; contents, pull-requests: read
 */
import { pathToFileURL } from "node:url";

import { githubGet } from "../scripts/github-get.mjs";

export const VERSION_BRANCH = "changeset-release/release";
const ARTIFACTS = { file: "release-artifacts.yml", inputs: (sha) => ({ ref: sha }) };
/** In the order they start. */
export const VERSION_PR_CHECKS = [
  { file: "ci.yml", inputs: () => ({}) },
  ARTIFACTS,
  { file: "release-candidate.yml", inputs: () => ({ "dry-run": "true" }) },
];
export const RELEASE_CHECKS = [ARTIFACTS];

const active = (run) => run.status !== "completed";
const title = (run) => run.display_title ?? "";
const realCandidate = (run) => title(run).startsWith("Release candidate v");
const probeOnly = (run) => title(run).startsWith("Cloud RC probe only");

/**
 * Whether `run` tests `sha`, so that it needs no other: going on, or passed. An
 * artifacts run started by hand on this branch with another `ref` counts too:
 * the API doesn't list inputs. Publishing would then refuse its artifacts.
 */
const counts = (run, sha) =>
  run.head_sha === sha &&
  run.event === "workflow_dispatch" &&
  !probeOnly(run) &&
  (active(run) || run.conclusion === "success");

/**
 * The runs of older version pull request commits to cancel. The candidate comes
 * before the artifacts: it builds them itself when their run is cancelled.
 * Never cancelled: a real release candidate, or any run of a commit that has one
 * going on or that is already merged (`merged`), which is being released.
 *
 * @param {Record<string, object[]>} runs by workflow file, of VERSION_BRANCH
 */
export function supersededRuns(runs, { head, merged }) {
  const candidates = runs["release-candidate.yml"] ?? [];
  const keep = new Set([
    head,
    ...merged,
    ...candidates.filter((run) => active(run) && realCandidate(run)).map((run) => run.head_sha),
  ]);
  return ["release-candidate.yml", "release-artifacts.yml", "ci.yml"].flatMap((file) =>
    (runs[file] ?? []).filter(
      (run) =>
        active(run) &&
        run.event === "workflow_dispatch" &&
        run.head_branch === VERSION_BRANCH &&
        !keep.has(run.head_sha) &&
        !realCandidate(run) &&
        !probeOnly(run),
    ),
  );
}

const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * @param {object} api get(path), post(path, body): GitHub's REST API, in the repository
 * @returns {Promise<string>} the commit whose runs exist
 */
export async function dispatchReleaseChecks({
  api,
  owner,
  releaseSha,
  versionPr,
  log = console.log,
  sleep = wait,
  pollMs = 5_000,
  tries = 24,
}) {
  const branch = versionPr ? VERSION_BRANCH : "release";
  const checks = versionPr ? VERSION_PR_CHECKS : RELEASE_CHECKS;
  const headOf = async () => (await api.get(`git/ref/heads/${branch}`)).object.sha;
  const runsOf = async (file, query) =>
    (await api.get(`actions/workflows/${file}/runs?${new URLSearchParams(query)}`)).workflow_runs;
  const until = async (what, check) => {
    for (let i = 0; i < tries; i++) {
      const found = await check();
      if (found) return found;
      await sleep(pollMs);
    }
    throw new Error(`${what} (waited ${(tries * pollMs) / 1000} s)`);
  };

  if (versionPr) {
    // GitHub may answer with the state before changesets/action's push for a
    // moment: the commit to test is one that contains this push to release.
    await until(`${branch} doesn't contain ${releaseSha}`, async () => {
      const { status } = await api.get(`compare/${releaseSha}...${await headOf()}?per_page=1`);
      return status === "ahead";
    });
    await until(`no open pull request from ${branch}`, async () => {
      const query = { state: "open", base: "release", head: `${owner}:${branch}` };
      return (await api.get(`pulls?${new URLSearchParams(query)}`)).length > 0;
    });
  }

  for (let round = 1; round <= 3; round++) {
    const head = await headOf();
    if (!versionPr && head !== releaseSha) {
      log(`release has moved on to ${head}, whose own push starts its runs`);
      return head;
    }
    if (versionPr) {
      const closed = { state: "closed", base: "release", head: `${owner}:${branch}` };
      const merged = (
        await api.get(
          `pulls?${new URLSearchParams({ ...closed, sort: "updated", direction: "desc" })}`,
        )
      )
        .filter((pull) => pull.merged_at)
        .map((pull) => pull.head.sha);
      const runs = {};
      for (const { file } of checks) runs[file] = await runsOf(file, { branch, per_page: 50 });
      for (const run of supersededRuns(runs, { head, merged })) {
        log(`cancelling ${run.name} run ${run.id} of ${run.head_sha}: ${head} replaces it`);
        // It may have finished meanwhile, and a leftover run does no harm.
        await api
          .post(`actions/runs/${run.id}/cancel`)
          .catch((error) => log(`::warning::couldn't cancel run ${run.id}: ${error.message}`));
      }
    }

    const started = async (file) =>
      (await runsOf(file, { head_sha: head, per_page: 50 })).find((run) => counts(run, head));
    let moved = false;
    for (const { file, inputs } of checks) {
      if (!(await started(file)))
        await api.post(`actions/workflows/${file}/dispatches`, {
          ref: branch,
          inputs: inputs(head),
        });
      // A dispatch runs the branch's newest commit, which may be a later one.
      const run = await until(`${file} didn't start on ${head}`, async () => {
        moved = (await headOf()) !== head;
        return moved || (await started(file));
      });
      if (moved) break;
      log(`${file}: ${run.html_url}`);
    }
    if (!moved && (await headOf()) === head) return head;
    log(`${branch} moved while the runs of ${head} started; starting those of its newest commit`);
  }
  throw new Error(`${branch} kept moving; run Changesets Release PR again on release`);
}

async function main() {
  const { REPO: repo, GH_TOKEN: token, RELEASE_SHA: releaseSha, VERSION_PR } = process.env;
  if (!/^[0-9a-f]{40}$/.test(releaseSha ?? "")) throw new Error("RELEASE_SHA must be a commit SHA");
  if (!["true", "false"].includes(VERSION_PR)) throw new Error("VERSION_PR must be true or false");
  const versionPr = VERSION_PR === "true";
  const api = {
    get: (path) => githubGet(path, { repo, token }),
    async post(path, body) {
      const response = await fetch(`https://api.github.com/repos/${repo}/${path}`, {
        method: "POST",
        signal: AbortSignal.timeout(30_000),
        headers: {
          accept: "application/vnd.github+json",
          authorization: `Bearer ${token}`,
          "x-github-api-version": "2022-11-28",
        },
        body: JSON.stringify(body ?? {}),
      });
      if (!response.ok) throw new Error(`POST ${path} failed: ${response.status}`);
    },
  };
  const report = (sha, state, description) =>
    api.post(`statuses/${sha}`, {
      state,
      context: "release-checks",
      description,
      target_url: `https://github.com/${repo}/actions/runs/${process.env.GITHUB_RUN_ID}`,
    });
  try {
    const sha = await dispatchReleaseChecks({
      api,
      owner: repo.split("/")[0],
      releaseSha,
      versionPr,
    });
    await report(sha, "success", "Every run this commit needs has started");
  } catch (error) {
    console.error(`::error::${error.message}`);
    process.exitCode = 1;
    const branch = versionPr ? VERSION_BRANCH : "release";
    const { object } = await api.get(`git/ref/heads/${branch}`);
    await report(object.sha, "failure", "Not every run this commit needs has started");
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) await main();
