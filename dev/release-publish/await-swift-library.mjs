#!/usr/bin/env node
/**
 * Waits until the library a Swift package manifest names can be downloaded
 * from its public GitHub release and has the checksum the manifest pins.
 * SwiftPM does the same download, so a tag pushed before this passes gives
 * everyone who picks it a 404 (2.0.0-beta.11: its release stayed a draft).
 *
 * In GitHub Actions (GH_TOKEN with `actions: read`) it stops as soon as this
 * run's job that publishes the release has failed or been skipped.
 *
 * Usage: await-swift-library.mjs <Package.swift> <version> <minutes>
 */
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { pathToFileURL } from "node:url";

/** The one remote library in a manifest: its URL and SHA-256. */
export function remoteLibrary(manifest) {
  const found = [
    ...manifest.matchAll(/\burl:\s*"([^"]+\.zip)"\s*,\s*checksum:\s*"([0-9a-f]{64})"/g),
  ];
  if (found.length !== 1)
    throw new Error(`expected one remote library in the Swift manifest, found ${found.length}`);
  return { url: found[0][1], checksum: found[0][2] };
}

/** The job of release-publish.yml that makes the release public. */
export const RELEASE_JOB = "Publish the GitHub release";

/** Whether this attempt of the run has ended RELEASE_JOB without publishing. */
export async function releaseGivenUp(env = process.env, request = fetch) {
  const { GH_TOKEN, GITHUB_REPOSITORY, GITHUB_RUN_ID, GITHUB_RUN_ATTEMPT } = env;
  if (!GH_TOKEN || !GITHUB_RUN_ID) return false;
  try {
    const response = await request(
      `https://api.github.com/repos/${GITHUB_REPOSITORY}/actions/runs/${GITHUB_RUN_ID}/attempts/${GITHUB_RUN_ATTEMPT}/jobs?per_page=100`,
      { headers: { authorization: `Bearer ${GH_TOKEN}` }, signal: AbortSignal.timeout(30_000) },
    );
    if (!response.ok) return false;
    const job = (await response.json()).jobs?.find(({ name }) => name === RELEASE_JOB);
    return job?.status === "completed" && job.conclusion !== "success";
  } catch {
    return false; // Only a shortcut: the deadline still ends the wait.
  }
}

/** Resolves once `url` serves `checksum`. Another file is an error at once. */
export async function awaitLibrary(
  { url, checksum },
  { deadline, everyMs = 15_000, log = console.log, request = fetch, givenUp = async () => false },
) {
  for (;;) {
    let state;
    try {
      const response = await request(url, { signal: AbortSignal.timeout(120_000) });
      if (response.ok) {
        const actual = createHash("sha256");
        for await (const chunk of response.body) actual.update(chunk);
        const digest = actual.digest("hex");
        if (digest === checksum) return;
        state = new Error(`${url} has SHA-256 ${digest}, but the Swift package pins ${checksum}`);
      } else {
        await response.body?.cancel();
        state = `HTTP ${response.status}`;
      }
    } catch (error) {
      state = String(error?.message ?? error);
    }
    if (state instanceof Error) throw state;
    if (Date.now() + everyMs > deadline)
      throw new Error(`${url} still isn't public (${state}): is the GitHub release a draft?`);
    if (await givenUp())
      throw new Error(
        `${url} won't become public in this attempt: "${RELEASE_JOB}" failed or was skipped. Nothing was pushed; fix that, then "Re-run failed jobs".`,
      );
    log(`Not public yet (${state}); trying again in ${everyMs / 1000} s`);
    await new Promise((resolve) => setTimeout(resolve, everyMs));
  }
}

if (import.meta.url === pathToFileURL(process.argv[1]).href) {
  const [manifestPath, version, minutes] = process.argv.slice(2);
  try {
    if (!manifestPath || !version || !(Number(minutes) >= 0))
      throw new Error("usage: await-swift-library.mjs <Package.swift> <version> <minutes>");
    const library = remoteLibrary(readFileSync(manifestPath, "utf8"));
    if (!library.url.includes(`/releases/download/v${version}/`))
      throw new Error(`the Swift manifest downloads ${library.url}, not ${version}'s release`);
    await awaitLibrary(library, {
      deadline: Date.now() + Number(minutes) * 60_000,
      givenUp: releaseGivenUp,
    });
    console.log(`${library.url} is public and matches ${library.checksum}`);
  } catch (error) {
    console.error(`::error::${error.message}`);
    process.exitCode = 1;
  }
}
