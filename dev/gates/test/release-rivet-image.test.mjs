// The Rivet Node base image is built and smoke-tested before the publish
// approval (a failure blocks `ready` and every publish leg), and the publish
// leg pushes that exact image, only in publish mode, never as `latest` and
// never over an existing tag.
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { parse } from "yaml";

const root = path.resolve(import.meta.dirname, "../../..");
const workflow = parse(
  fs.readFileSync(path.join(root, ".github/workflows/release-publish.yml"), "utf8"),
);
const jobs = workflow.jobs;
const needsOf = (name) => [jobs[name].needs ?? []].flat();
const run = (job) => (job.steps ?? []).map((step) => step.run ?? "").join("\n");

// Every job `name` waits on, directly or not.
function ancestors(name, seen = new Set()) {
  for (const need of needsOf(name)) {
    if (!seen.has(need)) {
      seen.add(need);
      ancestors(need, seen);
    }
  }
  return seen;
}

const builders = Object.keys(jobs).filter((name) => /docker build\b/.test(run(jobs[name])));
const smokers = Object.keys(jobs).filter((name) => /image\/smoke\.sh\b/.test(run(jobs[name])));
const pushers = Object.keys(jobs).filter((name) => /docker push\b/.test(run(jobs[name])));

test("the image is built and smoke-tested in one job before `ready`", () => {
  assert.deepEqual(builders, ["rivet-image"]);
  assert.deepEqual(smokers, ["rivet-image"]);
  assert.ok(needsOf("ready").includes("rivet-image"), "ready needs rivet-image");
  assert.match(jobs.ready.if, /needs\.rivet-image\.result == 'success'/);
  const build = jobs["rivet-image"];
  assert.ok(!ancestors("rivet-image").has("ready"), "rivet-image runs before the approval");
  assert.equal(build.environment, undefined, "the build doesn't wait for an approval");
  assert.ok(!("packages" in (build.permissions ?? {})), "the build can't push");
  assert.ok(!("id-token" in (build.permissions ?? {})), "the build has no OIDC token");
});

test("the build uses the checksummed, attested release-rivet binary", () => {
  const script = run(jobs["rivet-image"]);
  assert.match(script, /gh run download "\$\{RUN\}" -n release-rivet/);
  assert.match(script, /sha256sum --strict -c jazz-rivet-linux-x64\.sha256/);
  assert.match(script, /gh attestation verify .*jazz-rivet-linux-x64/);
  assert.match(script, /docker save /);
  const upload = jobs["rivet-image"].steps.find((step) =>
    step.uses?.startsWith("actions/upload-artifact@"),
  );
  assert.equal(upload?.with?.name, "rivet-image");
});

test("the publish leg pushes the tested image only in publish mode", () => {
  assert.deepEqual(pushers, ["rivet-image-publish"]);
  const job = jobs["rivet-image-publish"];
  assert.ok(ancestors("rivet-image-publish").has("ready"), "the push waits for the approval");
  assert.ok(needsOf("rivet-image-publish").includes("rivet-image"));
  assert.equal(job.environment, "${{ inputs.mode == 'publish' && 'publish' || '' }}");
  assert.match(run(job), /docker load /);
  assert.doesNotMatch(run(job), /docker build\b/);
  for (const step of job.steps) {
    if (/docker (push|login)\b/.test(step.run ?? "") || step.uses?.startsWith("actions/attest")) {
      assert.match(
        step.if ?? "",
        /inputs\.mode == 'publish'|steps\.push\.outputs\.digest/,
        step.name,
      );
    }
  }
  const push = job.steps.find((step) => step.id === "push");
  assert.equal(push.if, "inputs.mode == 'publish'");
  // The tag comes from the validated version through env, never `latest`.
  assert.match(push.run, /"\$\{REPOSITORY\}:\$\{VERSION\}"/);
  assert.doesNotMatch(push.run, /\$\{\{|:latest\b/);
  // An existing tag is left alone, so a re-run can't replace it.
  assert.match(push.run, /manifests\/\$\{VERSION\}/);
  assert.match(push.run, /200\)[\s\S]*exit 0/);
  assert.deepEqual(job.permissions, {
    contents: "read",
    packages: "write",
    "id-token": "write",
    attestations: "write",
  });
  for (const [name, other] of Object.entries(jobs)) {
    if (name !== "rivet-image-publish") {
      assert.ok(!("packages" in (other.permissions ?? {})), `${name} has no packages permission`);
    }
  }
  assert.ok(!("packages" in (workflow.permissions ?? {})));
});

test("finalize waits for the image", () => {
  assert.ok(needsOf("finalize").includes("rivet-image-publish"));
  assert.match(jobs.finalize.if, /needs\.rivet-image-publish\.result == 'success'/);
});

test("the Dockerfile's base image is pinned by digest", () => {
  const dockerfile = fs.readFileSync(path.join(root, "crates/jazz-rivet/image/Dockerfile"), "utf8");
  const froms = dockerfile.split("\n").filter((line) => /^FROM\s/i.test(line));
  assert.ok(froms.length > 0);
  for (const from of froms) assert.match(from, /@sha256:[0-9a-f]{64}(\s|$)/, from);
});
