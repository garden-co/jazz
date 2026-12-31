#!/usr/bin/env node
/**
 * Whether a push to `release` leads to a version pull request
 * (changeset-release/release): prints "true" when a changeset is still to be
 * released, else "false". changesets/action opens or updates the pull request
 * in exactly that case: changesets listed in pre.json are released already, and
 * ones that name no package release nothing.
 *
 * CI and changesets-release-pr.yml both ask this, so a push is tested and built
 * either on `release` or on the version pull request, never on neither.
 */
import { existsSync, readdirSync, readFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";

export function pendingChangesets(root) {
  const dir = join(root, ".changeset");
  const pre = join(dir, "pre.json");
  const state = existsSync(pre) ? JSON.parse(readFileSync(pre, "utf8")) : { changesets: [] };
  // Leaving prerelease mode releases every changeset again.
  const released = new Set(state.mode === "exit" ? [] : state.changesets);
  return readdirSync(dir)
    .filter((file) => file.endsWith(".md") && !file.startsWith(".") && !/^readme\.md$/i.test(file))
    .map((file) => file.slice(0, -".md".length))
    .filter((id) => !released.has(id))
    .filter((id) => {
      const [, frontMatter = ""] = readFileSync(join(dir, `${id}.md`), "utf8").split(/^---\s*$/m);
      return frontMatter.trim() !== "";
    })
    .sort();
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const pending = pendingChangesets(resolve(process.argv[2] ?? "."));
  console.error(`${pending.length} changesets to release: ${pending.slice(0, 5).join(", ")}`);
  console.log(pending.length > 0);
}
