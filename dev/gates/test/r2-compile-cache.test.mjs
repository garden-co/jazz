import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { parse } from "yaml";
import { run, signedHeaders } from "../../ci/r2-cache-credentials.mjs";
import { exactCiEnvironment } from "../local-ci-equivalent.mjs";

const root = path.resolve(import.meta.dirname, "../../..");
const yaml = (file) => parse(fs.readFileSync(path.join(root, file), "utf8"));
const now = Date.parse("2027-01-01T00:00:00Z");
const answer = {
  accessKeyId: "ab12",
  secretAccessKey: "0f".repeat(32),
  sessionToken: "and0L3Rva2Vu",
  endpoint: "https://abc123.r2.cloudflarestorage.com",
  bucket: "test-cache",
  prefix: "jazz-ci/v1/production/blacksmith-v1",
};
const signedIn = {
  AWS_ACCESS_KEY_ID: "AKID",
  AWS_SECRET_ACCESS_KEY: "SECRET",
  AWS_SESSION_TOKEN: "token",
  CACHE_REGION: "us-east-2",
  CACHE_FUNCTION: "jazz-ci-r2-cache-read",
};
const off = {
  SHARED_COMPILE_CACHE: "off",
  AWS_ACCESS_KEY_ID: "",
  AWS_SECRET_ACCESS_KEY: "",
  AWS_SESSION_TOKEN: "",
};
const temporary = (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "r2-cache-"));
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
  return directory;
};
/** What a file in $GITHUB_ENV's format sets; the last value of a name wins. */
const exportsIn = (file) =>
  Object.fromEntries(
    fs
      .readFileSync(file, "utf8")
      .split("\n")
      .filter(Boolean)
      .map((line) => [line.slice(0, line.indexOf("=")), line.slice(line.indexOf("=") + 1)]),
  );
const credentials = async (t, { env = {}, respond }) => {
  const file = path.join(temporary(t), "env");
  const lines = [];
  const calls = [];
  const fetch = async (url, options) => {
    calls.push({ url: String(url), options });
    return respond();
  };
  await run({
    env: { ...signedIn, GITHUB_ENV: file, ...env },
    fetch,
    now,
    log: (line) => lines.push(line),
  });
  return { exported: exportsIn(file), lines, calls };
};

test("the call to the function is signed as AWS expects", () => {
  const url = new URL(
    "https://lambda.us-east-2.amazonaws.com/2015-03-31/functions/jazz-ci-r2-cache-read/invocations",
  );
  const headers = signedHeaders({
    url,
    body: "",
    region: "us-east-2",
    credentials: { accessKeyId: "AKID", secretAccessKey: "SECRET", sessionToken: "token" },
    now,
  });
  // The signature botocore computes for the same request.
  assert.equal(
    headers.authorization,
    "AWS4-HMAC-SHA256 Credential=AKID/20270101/us-east-2/lambda/aws4_request, SignedHeaders=host;x-amz-date;x-amz-security-token, Signature=b3def5cefca9de9da3f9639db39fa88fbbf0c57ab7cbb7c7d5975897510d3ddd",
  );
});

test("R2's credentials replace the AWS ones and are masked", async (t) => {
  const { exported, lines, calls } = await credentials(t, { respond: () => Response.json(answer) });
  assert.deepEqual(exported, {
    AWS_ACCESS_KEY_ID: "ab12",
    AWS_SECRET_ACCESS_KEY: answer.secretAccessKey,
    AWS_SESSION_TOKEN: answer.sessionToken,
    SCCACHE_BUCKET: "test-cache",
    SCCACHE_ENDPOINT: answer.endpoint,
    SCCACHE_REGION: "auto",
    SCCACHE_S3_USE_SSL: "true",
    SCCACHE_S3_KEY_PREFIX: answer.prefix,
  });
  assert.deepEqual(lines.slice(0, 2), [
    `::add-mask::${answer.secretAccessKey}`,
    `::add-mask::${answer.sessionToken}`,
  ]);
  assert.equal(calls.length, 1);
});

test("macOS jobs keep their own folder per minimum OS", async (t) => {
  const { exported } = await credentials(t, {
    env: { CACHE_SUBFOLDER: "apple-ios15.1" },
    respond: () => Response.json(answer),
  });
  assert.equal(exported.SCCACHE_S3_KEY_PREFIX, `${answer.prefix}/apple-ios15.1`);
});

test("any failure turns the shared cache off, once, without printing the answer", async (t) => {
  const secret = answer.secretAccessKey;
  const cases = {
    unreachable: () => {
      throw new TypeError("fetch failed");
    },
    refused: () => new Response(secret, { status: 403 }),
    "function error": () =>
      new Response(secret, { status: 200, headers: { "x-amz-function-error": "Unhandled" } }),
    "not JSON": () => new Response(secret),
    "a field missing": () => Response.json({ ...answer, sessionToken: undefined }),
    "another host": () => Response.json({ ...answer, endpoint: "https://example.com" }),
    "a second line": () => Response.json({ ...answer, bucket: "a\nPATH=/tmp" }),
  };
  for (const [name, respond] of Object.entries(cases)) {
    const { exported, lines, calls } = await credentials(t, { respond });
    assert.deepEqual(exported, off, name);
    assert.equal(calls.length, 1, `${name}: tried once`);
    assert.match(lines.join("\n"), /^::warning::Compiling without the shared compile cache/, name);
    assert.ok(!lines.join("\n").includes(secret), `${name}: printed the answer`);
  }
  const { exported, calls } = await credentials(t, {
    env: { AWS_SESSION_TOKEN: "" },
    respond: () => Response.json(answer),
  });
  assert.deepEqual(exported, off, "not signed in");
  assert.equal(calls.length, 0);
});

test("the CI partitions accept what a job without credentials exports", async (t) => {
  const { exported } = await credentials(t, { respond: () => new Response("", { status: 403 }) });
  assert.deepEqual(exported, off);
  assert.deepEqual(exactCiEnvironment({ PATH: "/bin", ...exported }), { PATH: "/bin", ...off });
});

// A stand-in for sccache whose server starts only if the chain it is given works.
const startSteps = [
  [".github/actions/setup-blacksmith/action.yml", "Start isolated sccache daemon"],
  [".github/actions/setup-build/action.yml", "sccache --start-server"],
  [".github/actions/apple-sccache/action.yml", "Start sccache"],
];
const start = (t, [file, wanted], env, { remoteWorks }) => {
  const directory = temporary(t);
  const bin = path.join(directory, "bin");
  fs.mkdirSync(bin);
  fs.writeFileSync(
    path.join(bin, "sccache"),
    `#!/usr/bin/env bash
[[ "$1" == --start-server ]] || exit 0
echo "\${SCCACHE_MULTILEVEL_CHAIN:-none}" >> "${directory}/starts"
[[ "\${SCCACHE_MULTILEVEL_CHAIN:-none}" != *s3* || ${remoteWorks} == true ]]
`,
    { mode: 0o755 },
  );
  const step = yaml(file).runs.steps.find(
    ({ name, run }) => name === wanted || run?.includes(wanted),
  );
  // setup-build's first branch is for provisioned runners.
  const script = step.run.replaceAll("${{ steps.provisioned-tools.outputs.active }}", "false");
  assert.doesNotMatch(script, /\$\{\{/, `${file}: an expression this test doesn't fill in`);
  const result = spawnSync("bash", ["-e", "-o", "pipefail", "-c", script], {
    encoding: "utf8",
    env: {
      PATH: `${bin}:${process.env.PATH}`,
      GITHUB_ENV: path.join(directory, "env"),
      GITHUB_PATH: path.join(directory, "path"),
      GITHUB_WORKSPACE: directory,
      RUNNER_TEMP: directory,
      HOME: directory,
      ...env,
    },
  });
  const starts = path.join(directory, "starts");
  return {
    ...result,
    starts: fs.existsSync(starts) ? fs.readFileSync(starts, "utf8").trim().split("\n") : [],
    chain: exportsIn(path.join(directory, "env")).SCCACHE_MULTILEVEL_CHAIN,
  };
};
const r2 = { ENABLE_S3: "true", SCCACHE_BUCKET: "b", SCCACHE_ENDPOINT: answer.endpoint };

for (const step of startSteps) {
  const apple = step[0].includes("apple");
  // apple-sccache chooses the chain in the step before.
  const remote = apple ? { SCCACHE_MULTILEVEL_CHAIN: "disk,s3" } : {};
  test(`${step[0]}: R2 out of reach means a disk cache, not a red job`, (t) => {
    const broken = start(t, step, { ...r2, ...remote }, { remoteWorks: false });
    assert.equal(broken.status, 0, broken.stderr);
    assert.deepEqual(broken.starts, ["disk,s3", "disk"]);
    assert.equal(broken.chain, "disk", "later steps must not select the remote store");
    assert.match(broken.stdout, /::warning::/);
  });
  test(`${step[0]}: R2 and S3 work as before, and S3 out of reach still fails`, (t) => {
    const s3 = { ENABLE_S3: "true", SCCACHE_BUCKET: "b", ...remote };
    for (const env of [{ ...r2, ...remote }, s3]) {
      const works = start(t, step, env, { remoteWorks: true });
      assert.equal(works.status, 0, works.stderr);
      assert.deepEqual(works.starts, ["disk,s3"]);
      if (!apple) assert.equal(works.chain, "disk,s3");
    }
    assert.notEqual(start(t, step, s3, { remoteWorks: false }).status, 0);
  });
  if (!apple)
    test(`${step[0]}: without credentials only the disk cache starts`, (t) => {
      const without = start(
        t,
        step,
        { ENABLE_S3: "true", SHARED_COMPILE_CACHE: "off" },
        { remoteWorks: false },
      );
      assert.equal(without.status, 0, without.stderr);
      assert.deepEqual(without.starts, ["none"]);
    });
}

test("macOS jobs sign in only where a role trusts the ref", (t) => {
  const { run: script } = yaml(".github/actions/apple-sccache/action.yml").runs.steps.find(
    ({ id }) => id === "tier",
  );
  const role = (EVENT, REF, TRUSTED_PR = "false") => {
    const output = path.join(temporary(t), "output");
    const { status, stderr } = spawnSync("bash", ["-e", "-o", "pipefail", "-c", script], {
      encoding: "utf8",
      env: {
        PATH: process.env.PATH,
        GITHUB_OUTPUT: output,
        EVENT,
        REF,
        TRUSTED_PR,
        WRITER: "writer",
        READER: "reader",
      },
    });
    assert.equal(status, 0, stderr);
    return exportsIn(output).role;
  };
  for (const event of ["push", "schedule", "workflow_dispatch"])
    assert.equal(role(event, "refs/heads/main"), "writer", event);
  assert.equal(role("pull_request", "refs/pull/1/merge", "true"), "reader");
  assert.equal(role("pull_request", "refs/pull/1/merge"), "");
  for (const ref of ["release", "changeset-release/main", "a-branch"])
    for (const event of ["push", "workflow_dispatch"])
      assert.equal(role(event, `refs/heads/${ref}`), "", `${event} on ${ref}`);
});

test("one variable chooses the store, and each job calls only the function of its role", () => {
  const { jobs } = yaml(".github/workflows/ci-suite.yml");
  let seen = 0;
  for (const [name, { steps = [] }] of Object.entries(jobs)) {
    for (const step of steps.filter((step) =>
      step.name?.startsWith("Authenticate trusted sccache"),
    ))
      assert.equal(step["continue-on-error"], "${{ vars.SCCACHE_STORE == 'r2' }}", name);
    const step = steps.find((step) => step.name === "Export trusted sccache configuration");
    if (!step) continue;
    seen++;
    assert.equal(step.env.CACHE_STORE, "${{ vars.SCCACHE_STORE }}", name);
    assert.equal(
      step.env.CACHE_FUNCTION,
      "jazz-ci-r2-cache-${{ inputs.sccache-write && 'write' || 'read' }}",
      name,
    );
  }
  assert.ok(seen > 10, `only ${seen} jobs use the shared cache`);
  for (const file of ["build-jazz-packages", "swift-mirror"]) {
    const uses = Object.values(yaml(`.github/workflows/${file}.yml`).jobs)
      .flatMap(({ steps = [] }) => steps)
      .filter(({ uses }) => uses === "./.github/actions/apple-sccache");
    assert.ok(uses.length > 0, file);
    for (const step of uses) assert.equal(step.with.store, "${{ vars.SCCACHE_STORE }}", file);
  }
});
