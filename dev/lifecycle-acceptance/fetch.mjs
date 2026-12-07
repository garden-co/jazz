// Downloads a candidate's release artifacts, fail closed.
// usage: node fetch.mjs <sha> <release-artifacts run id> <artifact>[,<artifact>...]
// Env: GH_TOKEN, LA_WORK. Writes $LA_WORK/candidate.json and $LA_WORK/artifacts/<name>/.
import { mkdirSync, readFileSync, renameSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { REPO, WORK, die, fetchStep, filesUnder, sha256, timed } from "./lib/common.mjs";
import { checkCandidate, checkFiles, checkJobs, checkManifest, checkRun, checkSums, findException } from "./lib/provenance.mjs";

const [sha, run, names] = process.argv.slice(2);
try {
  checkCandidate({ sha, run });
  const want = { sha, run, repo: REPO };
  const exception = findException(JSON.parse(readFileSync(new URL("exceptions.json", import.meta.url), "utf8")), want);
  checkRun(JSON.parse(fetchStep("gh", ["api", `repos/${REPO}/actions/runs/${run}`])), want, exception);
  console.log(`PROVENANCE run ${run} built ${sha}`);
  if (exception) {
    const { jobs } = JSON.parse(fetchStep("gh", ["run", "view", String(run), "-R", REPO, "--json", "jobs"]));
    console.log(`EXCEPTION run ${run}: ${checkJobs(jobs, exception)} non-success jobs, exactly the allowed ones; ${jobs.length - Object.keys(exception.jobs).length} jobs succeeded`);
    console.log(`NOTE ${exception.label}`);
  }

  const root = join(WORK, "artifacts");
  rmSync(root, { recursive: true, force: true });
  const download = (name) => {
    const dir = join(root, name);
    for (let attempt = 1; ; attempt++) {
      rmSync(dir, { recursive: true, force: true });
      mkdirSync(dir, { recursive: true });
      try {
        fetchStep("gh", ["run", "download", String(run), "-R", REPO, "-n", name, "-D", dir]);
        return dir;
      } catch (error) {
        // A partly written directory can't be resumed: start the download again.
        if (attempt === 3 || /no (valid )?artifact/i.test(error.message)) throw error;
      }
    }
  };

  const manifestFile = exception
    ? await synthesize(download, want, exception)
    : join(download("release-manifest"), "manifest.json");
  const manifest = JSON.parse(readFileSync(manifestFile, "utf8"));
  checkManifest(manifest, want);
  console.log(`MANIFEST ${await sha256(manifestFile)} ${manifest.version} tree ${manifest.tree}`);

  for (const name of names.split(",")) {
    await timed(`fetch ${name}`, async () => {
      const dir = exception ? join(root, name) : download(name);
      const found = new Map();
      for (const path of filesUnder(dir)) found.set(path, await sha256(join(dir, path)));
      console.log(`VERIFIED ${name}: ${checkFiles(manifest, name, found)} files match the manifest`);
    });
  }
  writeFileSync(
    join(WORK, "candidate.json"),
    JSON.stringify({ sha, run: String(run), version: manifest.version, tree: manifest.tree, ...(exception && { label: exception.label }) }, null, 2),
  );
} catch (error) {
  die(`fetch: ${error.message}`);
}

// Without a Manifest job: the artifacts it would have combined, each checked against the checksum
// file it carries, and the cross-checks it makes; then the manifest it would have written.
async function synthesize(download, { sha, run, repo }, exception) {
  const root = join(WORK, "artifacts");
  const sources = [
    ["release-languages", "language-artifacts", "SHA256SUMS-languages"],
    ["release-server", "release-server", "SHA256SUMS"],
    ["release-npm", "release-npm", "NPM-SHA256SUMS", ["rn-packages.json"]],
    ["release-maven", "jazz-kotlin-maven", null],
    ["release-swift", "JazzFFI.xcframework", null],
    ["release-swift-mirror", "jazz-swift-mirror", null],
  ];
  const files = [];
  for (const [name, source, sums, extra = []] of sources)
    await timed(`fetch ${name} (artifact ${source})`, async () => {
      const dir = download(source);
      const target = join(root, name);
      if (target !== dir) {
        rmSync(target, { recursive: true, force: true });
        renameSync(dir, target);
      }
      const found = new Map();
      for (const path of filesUnder(target)) found.set(path, await sha256(join(target, path)));
      if (sums) console.log(`VERIFIED ${name}: ${checkSums(readFileSync(join(target, sums), "utf8"), name, sums, found, extra)} files match ${sums}`);
      for (const [path, hash] of [...found].sort()) files.push({ artifact: name, path, sha256: hash });
    });
  const at = (name, path) => join(root, name, path);
  const hashOf = (name, path) => files.find((f) => f.artifact === name && f.path === path)?.sha256;
  // rn-packages.json is a receipt NPM-SHA256SUMS doesn't list: the tarballs it names must be the listed ones.
  for (const { tarball, sha256: hash } of JSON.parse(readFileSync(at("release-npm", "rn-packages.json"), "utf8")))
    if (hashOf("release-npm", tarball) !== hash) throw new Error(`release-npm: rn-packages.json says ${tarball} is ${hash}`);
  const npm = files.filter((f) => f.artifact === "release-npm").map((f) => f.path);
  const m = npm.map((f) => /^jazz-tools-(2\.\d+\.\d+(?:-[0-9a-z.]+)?)\.tgz$/.exec(f)).find(Boolean);
  if (!m) throw new Error("release-npm has no jazz-tools tarball to take the version from");
  const version = m[1];
  if (readFileSync(at("release-languages", "libjazz_ffi-source.txt"), "utf8").trim() !== sha)
    throw new Error("release-languages: libjazz_ffi-source.txt isn't the candidate sha");
  const jvm = files.some((f) => f.artifact === "release-maven" && f.path.startsWith(`jazz-kotlin-jvm/${version}/`)) ? "jazz-kotlin-jvm" : "jazz-kotlin";
  for (const [a, b] of [
    [`jazz-kotlin-${version}.jar`, `${jvm}/${version}/${jvm}-${version}.jar`],
    [`jazz-kotlin-android-${version}.aar`, `jazz-kotlin-android/${version}/jazz-kotlin-android-${version}.aar`],
  ]) {
    const x = hashOf("release-languages", a), y = hashOf("release-maven", b);
    if (!x || x !== y) throw new Error(`release-languages ${a} (${x}) isn't release-maven ${b} (${y})`);
  }
  const zip = readFileSync(at("release-swift", "JazzFFI.xcframework.zip.checksum"), "utf8").trim();
  if (hashOf("release-swift", "JazzFFI.xcframework.zip") !== zip) throw new Error("release-swift: the xcframework zip doesn't match its checksum");
  if (!readFileSync(at("release-swift-mirror", "Package.swift"), "utf8").includes(`releases/download/v${version}/JazzFFI.xcframework.zip`))
    throw new Error("release-swift-mirror: Package.swift doesn't point at this version's xcframework");
  console.log("CROSS-CHECKED ffi source sha, kotlin jar and aar against maven, xcframework checksum, swift mirror url");
  const tree = JSON.parse(fetchStep("gh", ["api", `repos/${repo}/git/commits/${sha}`])).tree.sha;
  const manifest = {
    schema: 1, sha, tree, version, repository: repo, workflow: "release-artifacts.yml", run_id: Number(run),
    synthesized: `by fetch.mjs under exception: ${exception.label}`, files,
  };
  const dir = join(root, "release-manifest");
  mkdirSync(dir, { recursive: true });
  writeFileSync(join(dir, "manifest.json"), JSON.stringify(manifest, null, 2) + "\n");
  return join(dir, "manifest.json");
}
