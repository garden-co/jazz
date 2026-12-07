// The pure half of fetch.mjs: what a candidate's run and manifest must say.
const SHA = /^[0-9a-f]{40}$/;
export const WORKFLOW = "release-artifacts.yml";

export function checkCandidate({ sha, run }) {
  if (!SHA.test(sha ?? "")) throw new Error(`sha must be a full commit sha, got '${sha}'`);
  if (!/^\d+$/.test(String(run ?? ""))) throw new Error(`run must be a run id, got '${run}'`);
}

export function checkRun(got, { sha, run, repo }, exception) {
  const want = [
    ["id", String(got.id), String(run)],
    ["head_sha", got.head_sha, sha],
    ["repository", got.repository?.full_name, repo],
    ["head_repository", got.head_repository?.full_name, repo],
    ["path", got.path, `.github/workflows/${WORKFLOW}`],
    ["conclusion", got.conclusion, exception ? "failure" : "success"],
  ];
  for (const [name, is, expected] of want)
    if (is !== expected) throw new Error(`run ${run}: ${name} is '${is}', not '${expected}'`);
  if (got.event !== "push" && got.event !== "workflow_dispatch")
    throw new Error(`run ${run} is a '${got.event}' run, not push or workflow_dispatch`);
}

export function checkManifest(manifest, { sha, run, repo }) {
  const want = [
    ["schema", manifest.schema, 1],
    ["sha", manifest.sha, sha],
    ["run_id", String(manifest.run_id), String(run)],
    ["repository", manifest.repository, repo],
    ["workflow", manifest.workflow, WORKFLOW],
  ];
  for (const [name, is, expected] of want)
    if (is !== expected) throw new Error(`manifest: ${name} is '${is}', not '${expected}'`);
  if (!/^2\.\d+\.\d+(-[0-9a-z.]+)?$/.test(manifest.version ?? ""))
    throw new Error(`manifest: odd version '${manifest.version}'`);
  if (!SHA.test(manifest.tree ?? "")) throw new Error("manifest: no tree");
}

/** An artifact holds exactly the manifest's files, byte for byte. */
export function checkFiles(manifest, artifact, found) {
  const listed = manifest.files.filter((file) => file.artifact === artifact);
  if (!listed.length) throw new Error(`manifest lists nothing for ${artifact}`);
  for (const { path, sha256 } of listed) {
    if (!found.has(path)) throw new Error(`${artifact}: ${path} is missing`);
    if (found.get(path) !== sha256)
      throw new Error(`${artifact}: ${path} has sha256 ${found.get(path)}, manifest ${sha256}`);
  }
  for (const path of found.keys())
    if (!listed.some((file) => file.path === path))
      throw new Error(`${artifact}: ${path} is not in the manifest`);
  return listed.length;
}

// A run that failed in a job the acceptance doesn't consume, accepted for that run and sha only
// (exceptions.json): its other jobs must all have succeeded, and its files are checked against the
// checksum files each artifact carries, as the skipped Manifest job would have.
export function findException(list, { sha, run }) {
  return list.find((e) => String(e.run) === String(run) && e.sha === sha);
}

export function checkJobs(jobs, exception) {
  const odd = jobs.filter((job) => job.conclusion !== "success");
  const want = Object.entries(exception.jobs);
  const got = odd.map((job) => `${job.name}=${job.conclusion}`).sort();
  const expected = want.map(([name, conclusion]) => `${name}=${conclusion}`).sort();
  if (JSON.stringify(got) !== JSON.stringify(expected))
    throw new Error(`run ${exception.run}: non-success jobs are [${got.join(", ")}], the exception allows exactly [${expected.join(", ")}]`);
  if (jobs.some((job) => job.status !== "completed")) throw new Error(`run ${exception.run} has unfinished jobs`);
  return got.length;
}

/** An artifact holds exactly the files its own checksum file lists, byte for byte. */
export function checkSums(text, artifact, sumsFile, found, extra = []) {
  const listed = new Map();
  for (const line of text.split("\n").filter(Boolean)) {
    const m = /^([0-9a-f]{64}) [ *](.+)$/.exec(line);
    if (!m) throw new Error(`${artifact}/${sumsFile}: odd line '${line}'`);
    listed.set(m[2].replace(/^\.\//, ""), m[1]);
  }
  if (!listed.size) throw new Error(`${artifact}/${sumsFile} lists nothing`);
  for (const [path, hash] of listed) {
    if (!found.has(path)) throw new Error(`${artifact}: ${path} is missing`);
    if (found.get(path) !== hash) throw new Error(`${artifact}: ${path} has sha256 ${found.get(path)}, ${sumsFile} ${hash}`);
  }
  for (const path of found.keys())
    if (path !== sumsFile && !extra.includes(path) && !listed.has(path)) throw new Error(`${artifact}: ${path} is not in ${sumsFile}`);
  return listed.size;
}
