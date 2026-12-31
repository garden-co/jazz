// The adopter gate's provenance step (adopter-gate.yml), run as written, with
// `gh` and the clock faked: which artifacts run it waits for, and what fails.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { parse } from "yaml";

const root = path.resolve(import.meta.dirname, "../..");
const workflow = parse(
  fs.readFileSync(path.join(root, ".github/workflows/adopter-gate.yml"), "utf8"),
);
const step = Object.values(workflow.jobs)
  .flatMap(({ steps }) => steps ?? [])
  .find(({ name }) => name?.startsWith("Require the artifacts run's release manifest"));
assert.ok(step, "adopter-gate.yml has the provenance step");

const COMMIT = "a".repeat(40);

/**
 * Runs the step in run 1 for artifacts run `run`, which answers
 * `in_progress` for `pending` polls (each a faked 30 s) and then ends
 * `conclusion`, holding a manifest for `manifestSha` unless that is null.
 */
function provenance({ run, pending = 0, conclusion = "success", manifestSha = COMMIT }) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "provenance-"));
  try {
    const bin = path.join(dir, "bin");
    fs.mkdirSync(bin);
    const tool = (name, body) =>
      fs.writeFileSync(path.join(bin, name), `#!/usr/bin/env bash\n${body}\n`, { mode: 0o755 });
    fs.writeFileSync(path.join(dir, "clock"), "0");
    fs.writeFileSync(path.join(dir, "polls"), "0");
    tool("date", `cat "${dir}/clock"`);
    tool("sleep", `echo $(( $(cat "${dir}/clock") + $1 )) > "${dir}/clock"`);
    tool("timeout", 'shift; exec "$@"');
    tool(
      "gh",
      `case "$*" in
  *"--json status"*)
    n=$(( $(cat "${dir}/polls") + 1 )); echo $n > "${dir}/polls"
    [ $n -gt ${pending} ] && echo completed || echo in_progress ;;
  *"--json conclusion"*) echo ${conclusion} ;;
  *"run download"*)
    [ -n "${manifestSha ?? ""}" ] || exit 1
    while [ $# -gt 1 ]; do [ "$1" = -D ] && out=$2; shift; done
    mkdir -p "$out"; echo '{"sha":"${manifestSha}"}' > "$out/manifest.json" ;;
  *) exit 64 ;;
esac`,
    );
    const result = spawnSync("bash", ["-e", "-c", step.run], {
      cwd: dir,
      encoding: "utf8",
      env: {
        ...process.env,
        PATH: `${bin}:${process.env.PATH}`,
        RUNNER_TEMP: dir,
        GITHUB_REPOSITORY: "o/r",
        GITHUB_RUN_ID: "1",
        RUN: run,
        EXPECT: COMMIT,
      },
      timeout: 30_000,
    });
    assert.equal(result.status, 0, result.stderr);
    return {
      verdict: fs.readFileSync(path.join(dir, "results/provenance/provenance.txt"), "utf8"),
      polls: Number(fs.readFileSync(path.join(dir, "polls"), "utf8")),
    };
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

test("artifacts built by this run are checked without waiting for the run to finish", () => {
  const { verdict, polls } = provenance({ run: "1", pending: Infinity });
  assert.match(verdict, /^PASS /);
  assert.equal(polls, 0);
});

test("artifacts built by this run still fail without a manifest for this commit", () => {
  assert.match(provenance({ run: "1", manifestSha: null }).verdict, /^FAIL .*release-manifest/);
  assert.match(provenance({ run: "1", manifestSha: "b".repeat(40) }).verdict, /^FAIL .*not 'a+'/);
});

test("a separate artifacts run is waited for, then checked", () => {
  const { verdict, polls } = provenance({ run: "2", pending: 3 });
  assert.match(verdict, /^PASS /);
  assert.equal(polls, 4);
});

test("a separate artifacts run fails when it hangs, fails, or has no manifest for this commit", () => {
  assert.match(provenance({ run: "2", pending: 1000 }).verdict, /^FAIL .*hasn't finished/);
  assert.match(provenance({ run: "2", conclusion: "failure" }).verdict, /^FAIL .*ended failure/);
  assert.match(provenance({ run: "2", manifestSha: null }).verdict, /^FAIL .*release-manifest/);
  assert.match(provenance({ run: "2", manifestSha: "b".repeat(40) }).verdict, /^FAIL .*not 'a+'/);
});
