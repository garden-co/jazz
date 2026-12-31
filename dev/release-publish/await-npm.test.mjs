import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { parse } from "yaml";
import { NOT_AWAITED, awaitServed, readPackages } from "./await-npm.mjs";

const root = path.resolve(import.meta.dirname, "../..");
const { jobs } = parse(
  fs.readFileSync(path.join(root, ".github/workflows/release-publish.yml"), "utf8"),
);
const sha512 = (content) => `sha512-${createHash("sha512").update(content).digest("base64")}`;
const packages = ["jazz-tools", "@garden-co/jazz-napi-linux-x64-gnu"].map((name) => ({
  spec: `${name}@1.2.3`,
  integrity: sha512(name),
}));

/** A registry that lists each package from its nth answer on, and its file `fileLag` answers later. */
function registry(from, { fileLag = 0, integrity = sha512 } = {}) {
  const asked = {};
  const log = [];
  return {
    asked,
    log,
    async request(url, { method = "GET" } = {}) {
      assert.ok(url.startsWith("https://registry.npmjs.org/"), url);
      if (method === "HEAD") {
        const name = url.slice("https://registry.npmjs.org/".length, -".tgz".length);
        return new Response(null, { status: asked[name] >= from[name] + fileLag ? 200 : 404 });
      }
      const name = decodeURIComponent(url.slice("https://registry.npmjs.org/".length));
      asked[name] = (asked[name] ?? 0) + 1;
      const answer = from[name];
      if (answer === "error") throw new Error("socket hang up");
      if (answer === undefined) return new Response("{}", { status: 404 });
      const versions = { "1.2.2": { dist: { tarball: "old" } } };
      if (asked[name] >= answer)
        versions["1.2.3"] = {
          dist: {
            tarball: `https://registry.npmjs.org/${name}.tgz`,
            integrity: integrity(name),
          },
        };
      return Response.json({ versions });
    },
  };
}
const wait = (npm, ms = 1_000, list = packages) =>
  awaitServed(list, {
    deadline: Date.now() + ms,
    everyMs: 1,
    log: (line) => npm.log.push(line),
    request: npm.request,
  });

test("waits for the slowest package, and asks only for those still missing", async () => {
  const npm = registry({ "jazz-tools": 4, "@garden-co/jazz-napi-linux-x64-gnu": 1 });
  await wait(npm);
  assert.deepEqual(npm.asked, { "jazz-tools": 4, "@garden-co/jazz-napi-linux-x64-gnu": 1 });
});

test("a listed version counts only once its file can be downloaded", async () => {
  const npm = registry(
    { "jazz-tools": 1, "@garden-co/jazz-napi-linux-x64-gnu": 1 },
    { fileLag: 2 },
  );
  await wait(npm);
  assert.equal(npm.asked["jazz-tools"], 3);
  assert.ok(npm.log.some((line) => line.includes("its file answers HTTP 404")));
});

test("at the deadline it names what is missing and says npm had accepted it", async () => {
  for (const [answer, why] of [
    [Infinity, "version not listed"],
    [undefined, "HTTP 404"],
    ["error", "socket hang up"],
  ]) {
    const npm = registry({ "jazz-tools": answer, "@garden-co/jazz-napi-linux-x64-gnu": 1 });
    await assert.rejects(wait(npm, 20), (error) => {
      assert.match(error.message, /^npm accepted these packages but still doesn't serve them: /);
      assert.ok(error.message.includes(`jazz-tools@1.2.3 (${why}).`), error.message);
      assert.ok(!error.message.includes("jazz-napi"), "only what is missing");
      return true;
    });
  }
});

test("another file under our version fails at once", async () => {
  const from = { "jazz-tools": 1, "@garden-co/jazz-napi-linux-x64-gnu": 1 };
  const npm = registry(from, { integrity: () => sha512("someone else's") });
  await assert.rejects(wait(npm), /npm serves another file as jazz-tools@1\.2\.3/);
  assert.equal(npm.asked["jazz-tools"], 1);
});

const native = ["jazz-rn", "jazz-rn-android", "jazz-rn-ios"];
const withNative = [
  ...packages,
  ...native.map((name) => ({ spec: `${name}@1.2.3`, integrity: sha512(name) })),
];

test("the React Native packages don't hold up the release, but are named", async () => {
  assert.deepEqual([...NOT_AWAITED].sort(), native);
  const from = { "jazz-tools": 3, "@garden-co/jazz-napi-linux-x64-gnu": 1 };
  const late = { "jazz-rn": Infinity, "jazz-rn-android": 2, "jazz-rn-ios": undefined };
  const npm = registry({ ...from, ...late });
  // Still waits for the others, and reports only what is missing by then.
  assert.deepEqual(await wait(npm, 1_000, withNative), ["jazz-rn@1.2.3", "jazz-rn-ios@1.2.3"]);
  assert.equal(npm.asked["jazz-tools"], 3);

  const all = registry({ ...from, "jazz-rn": 1, "jazz-rn-android": 1, "jazz-rn-ios": 1 });
  assert.deepEqual(await wait(all, 1_000, withNative), []);

  // They excuse no other package.
  const stuck = registry({ ...from, ...late, "jazz-tools": Infinity });
  await assert.rejects(wait(stuck, 20, withNative), (error) => {
    assert.match(error.message, /jazz-tools@1\.2\.3/);
    assert.doesNotMatch(error.message, /jazz-rn/);
    return true;
  });
});

test("another file under a React Native package's version still stops the release", async () => {
  const from = { "jazz-tools": 1, "@garden-co/jazz-napi-linux-x64-gnu": 1, "jazz-rn-ios": 1 };
  const npm = registry(from, {
    integrity: (name) => sha512(name === "jazz-rn-ios" ? "someone else's" : name),
  });
  await assert.rejects(wait(npm, 1_000, withNative), /another file as jazz-rn-ios@1\.2\.3/);
});

test("nothing that is awaited needs a React Native package to install", () => {
  for (const dir of ["packages/jazz-tools", "packages/create-jazz", "crates/jazz-napi"]) {
    const pkg = JSON.parse(fs.readFileSync(path.join(root, dir, "package.json"), "utf8"));
    for (const name of native) {
      assert.equal(pkg.dependencies?.[name], undefined, `${dir} depends on ${name}`);
      assert.equal(pkg.optionalDependencies?.[name], undefined, `${dir} depends on ${name}`);
      if (pkg.peerDependencies?.[name])
        assert.equal(pkg.peerDependenciesMeta?.[name]?.optional, true, `${dir} needs ${name}`);
    }
  }
});

test("running it again continues the wait", async () => {
  const npm = registry({ "jazz-tools": Infinity, "@garden-co/jazz-napi-linux-x64-gnu": 1 });
  await assert.rejects(wait(npm, 10));
  const from = { "jazz-tools": 2, "@garden-co/jazz-napi-linux-x64-gnu": 1 };
  await wait(registry(from));
});

test("an empty, unreadable or incomplete list fails", () => {
  assert.deepEqual(readPackages(JSON.stringify(packages)), packages);
  const { integrity } = packages[0];
  for (const list of [
    undefined,
    "",
    "[]",
    "{}",
    "[null]",
    JSON.stringify([{ spec: "jazz-tools", integrity }]),
    JSON.stringify([{ spec: "../x@1.0.0", integrity }]),
    JSON.stringify([{ spec: "jazz-tools@latest", integrity }]),
    JSON.stringify([...packages, { spec: "jazz-wasm@1.2.3" }]),
  ])
    assert.throws(() => readPackages(list), /^Error: PACKAGES /, list);
  const script = path.join(import.meta.dirname, "await-npm.mjs");
  const env = { ...process.env, PACKAGES: "[]" };
  assert.throws(
    () => execFileSync(process.execPath, [script, "0"], { env, stdio: "pipe" }),
    /::error::PACKAGES lists nothing/,
  );
});

test("the GitHub release goes public only once npm serves every package", () => {
  const { npm, "npm-served": served, finalize, timings } = jobs;
  assert.deepEqual(served.needs, ["resolve", "npm"]);
  assert.ok(finalize.needs.includes("npm-served"));
  assert.match(finalize.if, /needs\.npm-served\.result == 'success' &&/);
  assert.ok(timings.needs.includes("npm-served"));
  assert.equal(served.env.PACKAGES, "${{ needs.npm.outputs.packages }}");
  assert.equal(npm.outputs.packages, "${{ steps.publish.outputs.packages }}");
  assert.match(npm.steps.find((s) => s.id === "publish").run, /npm-publish\.mjs npm /);

  // Its own job, so a re-run neither publishes nor asks for approval again.
  assert.equal(served.environment, undefined);
  assert.deepEqual(served.permissions, { contents: "read" });
  assert.equal(served["cache-mode"], "none");
  // The list comes from another job: data, never part of a script's text.
  assert.ok(!served.steps.some((s) => s.run?.includes("${{")));
  const wait = served.steps.find((s) => s.run?.includes('await-npm.mjs "${WAIT_MINUTES}"'));
  assert.equal(wait.if, "inputs.mode == 'publish'");
  // The wait ends on its own, with an explanation, before the job's limit.
  assert.equal(wait.env.WAIT_MINUTES, "20");
  assert.ok(served["timeout-minutes"] >= 25);
  assert.ok(!served.steps.some((s) => /npm publish|secrets\./.test(JSON.stringify(s))));
});

test("npm-publish hands over every package, also those a re-run finds on npm", () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "npm-publish-"));
  try {
    const bin = path.join(dir, "bin");
    const tarballs = path.join(dir, "npm");
    const calls = path.join(dir, "calls");
    const output = path.join(dir, "output");
    fs.mkdirSync(bin);
    fs.mkdirSync(tarballs);
    const names = [
      ...["jazz-wasm", "jazz-napi", "jazz-rn", "jazz-rn-android", "jazz-rn-ios", "jazz-tools"],
      "create-jazz",
      ...["a", "b", "c", "d", "e"].map((os) => `@garden-co/jazz-napi-${os}`),
    ];
    for (const [index, name] of names.entries()) {
      fs.mkdirSync(path.join(dir, `${index}/package`), { recursive: true });
      const manifest = path.join(dir, `${index}/package/package.json`);
      fs.writeFileSync(manifest, JSON.stringify({ name, version: "1.2.3" }));
      const tarball = path.join(tarballs, `${index}.tgz`);
      execFileSync("tar", ["-czf", tarball, "-C", path.join(dir, String(index)), "package"]);
    }
    const sums = execFileSync("sha256sum", fs.readdirSync(tarballs), { cwd: tarballs });
    fs.writeFileSync(path.join(tarballs, "NPM-SHA256SUMS"), sums);
    // jazz-wasm is on npm; npm accepted jazz-tools before but doesn't list it yet.
    const npm = `#!/bin/sh
echo "$@" >> "${calls}"
case "$*" in
  "view jazz-wasm@1.2.3 version") echo 1.2.3 ;;
  view*) exit 1 ;;
  publish*/5.tgz*) echo "npm error code E409 Cannot publish over previously staged version"; exit 1 ;;
esac
`;
    fs.writeFileSync(path.join(bin, "npm"), npm, { mode: 0o755 });
    execFileSync(
      process.execPath,
      [path.join(import.meta.dirname, "npm-publish.mjs"), tarballs, "1.2.3"],
      {
        env: { ...process.env, PATH: `${bin}:${process.env.PATH}`, GITHUB_OUTPUT: output },
        stdio: "pipe",
      },
    );
    const listed = readPackages(fs.readFileSync(output, "utf8").replace(/^packages=/, ""));
    const integrity = (index) => sha512(fs.readFileSync(path.join(tarballs, `${index}.tgz`)));
    assert.deepEqual(
      Object.fromEntries(listed.map((p) => [p.spec, p.integrity])),
      Object.fromEntries(names.map((name, index) => [`${name}@1.2.3`, integrity(index)])),
    );
    const published = fs.readFileSync(calls, "utf8").match(/^publish .*$/gm);
    assert.equal(published.length, names.length - 1, "jazz-wasm isn't published again");
    assert.ok(!published.some((call) => call.includes("/0.tgz")));
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
