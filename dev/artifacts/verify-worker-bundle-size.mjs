#!/usr/bin/env node
// Budget for a Cloudflare Worker that runs an app with `jazzWorker`, measured
// the way Cloudflare measures it: install the release tarballs with npm,
// bundle a minimal Worker with wrangler (a dry run: nothing is uploaded and no
// login is needed) and add up the files it would upload, uncompressed.
// Cloudflare refuses Workers over 64 MiB on every plan and has no compressed
// limit (https://developers.cloudflare.com/workers/platform/limits/).
//
//   node dev/artifacts/verify-worker-bundle-size.mjs <dir with *.tgz> <version>
//
// Fails (never warns) when the upload is over MAX_UPLOAD_BYTES, or when it
// lacks one of Jazz's server Wasm builds: that bundle isn't what users deploy.
import { spawnSync } from "node:child_process";
import {
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { installWithRetry, tarballFor, tarballOverrides } from "./verify-backend-function-size.mjs";

const MIB = 1024 * 1024;
export const CLOUDFLARE_LIMIT_BYTES = 64 * MIB;
// This Worker has almost no code of its own, so what is left below 64 MiB is
// all an app gets. It measured 27.3 MiB when this was set.
export const MAX_UPLOAD_BYTES = 30 * MIB;
// Exact pin: this runs in the release checks, on registry code.
const WRANGLER_VERSION = "4.177.0";
const REQUIRED_WASM = ["jazz_wasm_do_bg.wasm", "jazz_wasm_backend_bg.wasm"];

// The Worker from docs/content/docs/setup/deployment/cloudflare-durable-objects.mdx,
// with an empty app (a generated one calls bindApp too) and no routes of its
// own: it is bundled, never run.
const WORKER = `import { bindApp } from "jazz-tools";
import { createJazz } from "jazz-tools/backend";
import { durableObjects, jazzWorker, r2 } from "jazz-tools/cloudflare";

const worker = jazzWorker(
  (env) => ({
    jazz: createJazz({
      app: bindApp({}),
      permissions: {},
      store: durableObjects({ binding: env.JAZZ }),
      authenticate: async () => null,
    }),
    fetch: () => new Response("ok"),
  }),
  { blobs: (env) => r2(env.JAZZ_BLOBS) },
);
export const { JazzCore, JazzBackend } = worker;
export default worker;
`;

const WRANGLER_CONFIG = {
  name: "jazz-worker-size-check",
  main: "worker.js",
  compatibility_date: "2026-04-01",
  compatibility_flags: ["nodejs_compat"],
  durable_objects: {
    bindings: [
      { name: "JAZZ", class_name: "JazzCore" },
      { name: "JAZZ_BACKEND", class_name: "JazzBackend" },
    ],
  },
  migrations: [{ tag: "jazz-v1", new_sqlite_classes: ["JazzCore", "JazzBackend"] }],
  r2_buckets: [{ binding: "JAZZ_BLOBS", bucket_name: "jazz-worker-size-check" }],
};

const mib = (bytes) => (bytes / MIB).toFixed(1);

/** Whether wrangler uploads this file of its output directory. */
function isUploaded(file) {
  return file !== "README.md" && file !== "meta.json" && !file.endsWith(".map");
}

/**
 * Checks what wrangler would upload: `outputs` are [file, bytes] in its output
 * directory, `inputs` [source file, bytes] inside the main script. Returns the
 * receipt. Exported for tests.
 */
export function judgeUpload(outputs, inputs = []) {
  const uploaded = outputs.filter(([file]) => isUploaded(file));
  const total = uploaded.reduce((sum, [, bytes]) => sum + bytes, 0);
  const problems = [];
  if (total > MAX_UPLOAD_BYTES)
    problems.push(
      `Worker upload is ${mib(total)} MiB, over the ${mib(MAX_UPLOAD_BYTES)} MiB budget (Cloudflare's limit is ${mib(CLOUDFLARE_LIMIT_BYTES)} MiB)`,
    );
  for (const wasm of REQUIRED_WASM)
    if (!uploaded.some(([file]) => file.endsWith(wasm)))
      problems.push(`Worker upload lacks ${wasm}: the Worker could not run Jazz`);
  const top = [...uploaded.filter(([file]) => file.endsWith(".wasm")), ...inputs]
    .sort((a, b) => b[1] - a[1])
    .slice(0, 8)
    .map(([file, bytes]) => `${mib(bytes)} MiB ${file.replace(/^.*node_modules\//, "")}`);
  return { totalBytes: total, maxBytes: MAX_UPLOAD_BYTES, top, problems };
}

export async function verifyWorkerBundleSize(dirArg, version) {
  const dir = resolve(dirArg);
  const files = readdirSync(dir);
  const work = mkdtempSync(join(tmpdir(), "jazz-worker-size-"));
  try {
    writeFileSync(
      join(work, "package.json"),
      JSON.stringify(
        {
          name: "jazz-worker-size-check",
          private: true,
          type: "module",
          dependencies: {
            "jazz-tools": `file:${tarballFor(dir, files, "jazz-tools", version)}`,
            wrangler: WRANGLER_VERSION,
          },
          overrides: tarballOverrides(dir, files, version),
        },
        null,
        2,
      ),
    );
    writeFileSync(join(work, "worker.js"), WORKER);
    writeFileSync(join(work, "wrangler.json"), JSON.stringify(WRANGLER_CONFIG, null, 2));
    await installWithRetry(work);

    const out = join(work, "out");
    mkdirSync(out);
    const bundled = spawnSync(
      process.execPath,
      [
        join(work, "node_modules/wrangler/bin/wrangler.js"),
        "deploy",
        "--dry-run",
        "--outdir",
        out,
        "--metafile",
        join(out, "meta.json"),
      ],
      {
        cwd: work,
        encoding: "utf8",
        maxBuffer: 64 * MIB,
        // Registry code: it gets no token from this job's environment, and no
        // saved Cloudflare login from its home directory.
        env: { PATH: process.env.PATH, HOME: work, WRANGLER_SEND_METRICS: "false", CI: "1" },
      },
    );
    process.stdout.write(`${bundled.stdout ?? ""}${bundled.stderr ?? ""}`);
    if (bundled.status !== 0)
      throw new Error(
        `wrangler could not bundle the Worker (exit ${bundled.status}${bundled.error ? `, ${bundled.error.message}` : ""})`,
      );

    const outputs = readdirSync(out, { recursive: true })
      .map((file) => [file, statSync(join(out, file))])
      .filter(([, stat]) => stat.isFile())
      .map(([file, stat]) => [file, stat.size]);
    const meta = JSON.parse(readFileSync(join(out, "meta.json"), "utf8"));
    const inputs = Object.values(meta.outputs).flatMap((output) =>
      Object.entries(output.inputs).map(([file, { bytesInOutput }]) => [file, bytesInOutput]),
    );
    return judgeUpload(outputs, inputs);
  } finally {
    rmSync(work, { recursive: true, force: true });
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    const [dir, version] = process.argv.slice(2);
    if (!dir || !version)
      throw new Error("usage: verify-worker-bundle-size.mjs <dir with *.tgz> <version>");
    const receipt = await verifyWorkerBundleSize(dir, version);
    console.log(
      `minimal jazzWorker app: ${mib(receipt.totalBytes)} MiB uploaded (budget ${mib(receipt.maxBytes)} MiB, Cloudflare's limit ${mib(CLOUDFLARE_LIMIT_BYTES)} MiB)`,
    );
    for (const line of receipt.top) console.log(`  ${line}`);
    if (receipt.problems.length) {
      for (const problem of receipt.problems) console.log(`::error::${problem}`);
      process.exitCode = 1;
    }
  } catch (error) {
    console.log(`::error::Worker bundle size check failed: ${error.message}`);
    process.exitCode = 1;
  }
}
