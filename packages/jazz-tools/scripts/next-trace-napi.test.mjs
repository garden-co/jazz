// A Next.js route that starts `createJazz` works from only its traced files,
// as Vercel deploys it (B65-1). createJazz loads jazz.permissions.json through
// jazz-napi's loader. When it reached jazz-napi through a variable specifier,
// Turbopack folded that to a bare `import("jazz-napi")` in the server chunk.
// Next ships jazz-napi only under its hashed external alias, so on Vercel with
// pnpm every /jazz route answered 503: "Cannot find package 'jazz-napi'".
//
// The test packs jazz-tools, jazz-napi and jazz-wasm, plus the host's
// @garden-co/jazz-napi-<platform> package from the binary jazz-napi's prepack
// staged, with jazz-napi naming it as an optional dependency as publish does
// (the published jazz-napi carries no binary). It installs them in a pnpm app
// the way a user's install lays them out, and runs `next build` with
// `output: "standalone"`. That copies exactly the route's `.nft.json` trace
// into .next/standalone, which is the file set Vercel ships. It then moves the
// app's own node_modules away, starts the standalone server and requests the
// route. It also checks that the build ships no Jazz WASM, and that the
// Inspector still serves its page and the overlay's gzipped WASM from those files.
import test from "node:test";
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import {
  cpSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  renameSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join, relative } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { gunzipSync } from "node:zlib";

const packageDir = fileURLToPath(new URL("..", import.meta.url));
const repo = join(packageDir, "..", "..");
/** The version of `name` the repo installs (next at the root, react beside jazz-tools). */
function versionOf(name) {
  for (const from of [packageDir, repo]) {
    try {
      const manifest = createRequire(join(from, "package.json")).resolve(`${name}/package.json`);
      return JSON.parse(readFileSync(manifest, "utf8")).version;
    } catch {
      // Not installed there.
    }
  }
  throw new Error(`${name} isn't installed in the repo`);
}

/**
 * The environment of the consumer's install, build and server: without the
 * monorepo's sealed-artifact overrides (JAZZ_CORRECTNESS_*, NAPI_RS_*), so the
 * deployed copy loads the jazz-napi it ships, as on Vercel.
 */
const consumerEnv = Object.fromEntries(
  Object.entries(process.env).filter(
    ([key]) =>
      !/^JAZZ_CORRECTNESS_/.test(key) &&
      key !== "NAPI_RS_NATIVE_LIBRARY_PATH" &&
      key !== "NAPI_RS_FORCE_WASI",
  ),
);

function run(command, args, cwd, timeout = 600_000) {
  try {
    return execFileSync(command, args, {
      cwd,
      encoding: "utf8",
      stdio: "pipe",
      timeout,
      env: consumerEnv,
    });
  } catch (error) {
    error.message += `\n${error.stdout ?? ""}${error.stderr ?? ""}`;
    throw error;
  }
}

/** `pnpm pack` of a workspace package into `dest`, returning the tarball's path. */
function pack(dir, dest) {
  const before = new Set(readdirSync(dest));
  run("pnpm", ["pack", "--pack-destination", dest], dir);
  const tarball = readdirSync(dest).find((name) => !before.has(name) && name.endsWith(".tgz"));
  assert.ok(tarball, `pnpm pack wrote no tarball for ${dir}`);
  return join(dest, tarball);
}

/** napi-rs's platform suffix for this host, as the published packages name it. */
function hostPlatform() {
  const host = `${process.platform}-${process.arch}`;
  const suffix = {
    "linux-x64": "linux-x64-gnu",
    "linux-arm64": "linux-arm64-gnu",
    "darwin-x64": "darwin-x64",
    "darwin-arm64": "darwin-arm64",
    "win32-x64": "win32-x64-msvc",
  }[host];
  assert.ok(suffix, `no Jazz NAPI platform package for ${host}`);
  return suffix;
}

/**
 * The published layout: jazz-napi without a binary, naming the platform
 * package as an optional dependency (publish injects that), and the host's
 * platform package holding the binary jazz-napi's prepack staged, the one its
 * packed loader's fingerprint names.
 */
function packNativePair(dest) {
  const napiDir = join(repo, "crates", "jazz-napi");
  const napi = pack(napiDir, dest);
  const platform = hostPlatform();
  const name = `@garden-co/jazz-napi-${platform}`;
  const binary = `jazz-napi.${platform}.node`;
  const { version } = JSON.parse(readFileSync(join(napiDir, "package.json"), "utf8"));
  const platformDir = join(dest, `platform-${platform}`);
  mkdirSync(platformDir);
  cpSync(join(napiDir, binary), join(platformDir, binary));
  const [os, cpu, libc] = platform.split("-");
  writeFileSync(
    join(platformDir, "package.json"),
    JSON.stringify({
      name,
      version,
      main: binary,
      files: [binary],
      os: [os],
      cpu: [cpu],
      ...(libc === "gnu" ? { libc: ["glibc"] } : {}),
      license: "MIT",
    }),
  );
  const platformTarball = pack(platformDir, dest);
  // Add the optional dependency to the packed manifest, as publish's
  // "Sync jazz-napi platform package versions and optional deps" does.
  const unpacked = join(dest, "jazz-napi-unpacked");
  mkdirSync(unpacked);
  run("tar", ["-xzf", napi, "-C", unpacked], dest);
  const manifestPath = join(unpacked, "package", "package.json");
  const manifest = JSON.parse(readFileSync(manifestPath, "utf8"));
  manifest.optionalDependencies = { [name]: version };
  writeFileSync(manifestPath, JSON.stringify(manifest, null, 2));
  const published = join(dest, `published-jazz-napi-${version}.tgz`);
  run("tar", ["-czf", published, "-C", unpacked, "package"], dest);
  return { napi: published, platform: { name, tarball: platformTarball } };
}

/**
 * The packed jazz-tools with the Inspector UI staged in, as a release packs
 * it (build-jazz-packages.yml's "Stage inspector overlay assets into
 * jazz-tools"): the inspector's embedded build copied to
 * dist/dev/inspector-overlay/embedded and written into
 * dist/backend/inspector-ui-files.js. Staged into a copy of the tarball, by
 * the same script, so the workspace's own dist stays as the other suites
 * expect it.
 */
function withInspectorUi(tarball, dest) {
  const inspectorBuild = join(repo, "packages", "inspector", "dist-embedded");
  assert.ok(
    existsSync(join(inspectorBuild, "embedded.html")),
    "the inspector's embedded build is missing: pnpm --filter inspector run build:embedded",
  );
  // The script reads ../../inspector/dist-embedded from its own directory.
  const work = join(dest, "jazz-tools-with-inspector");
  cpSync(inspectorBuild, join(work, "inspector", "dist-embedded"), { recursive: true });
  run("tar", ["-xzf", tarball, "-C", work], dest);
  const scripts = join(work, "package", "scripts");
  mkdirSync(scripts, { recursive: true });
  cpSync(
    join(packageDir, "scripts", "stage-inspector-overlay.mjs"),
    join(scripts, "stage-inspector-overlay.mjs"),
  );
  run(process.execPath, [join(scripts, "stage-inspector-overlay.mjs")], work);
  rmSync(scripts, { recursive: true });
  const staged = join(dest, "jazz-tools-with-inspector.tgz");
  run("tar", ["-czf", staged, "-C", work, "package"], dest);
  return staged;
}

function consumerApp(root, tarballs) {
  writeFileSync(
    join(root, "package.json"),
    JSON.stringify({
      name: "next-trace-consumer",
      private: true,
      dependencies: {
        "jazz-tools": `file:${tarballs.tools}`,
        "jazz-napi": `file:${tarballs.napi}`,
        next: versionOf("next"),
        react: versionOf("react"),
        "react-dom": versionOf("react-dom"),
        // Next needs these for a .ts route and only installs them itself outside CI.
        typescript: versionOf("typescript"),
        "@types/react": versionOf("@types/react"),
        "@types/node": versionOf("@types/node"),
      },
    }),
  );
  writeFileSync(
    join(root, "pnpm-workspace.yaml"),
    [
      "packages: []",
      "minimumReleaseAge: 0",
      "overrides:",
      `  jazz-wasm: file:${tarballs.wasm}`,
      `  jazz-napi: file:${tarballs.napi}`,
      `  "${tarballs.platform.name}": file:${tarballs.platform.tarball}`,
      // Install scripts the app doesn't need; pnpm 11 refuses to leave them undecided.
      "allowBuilds:",
      "  sharp: false",
      "  protobufjs: false",
      "",
    ].join("\n"),
  );
  // As the docs configure it.
  writeFileSync(
    join(root, "next.config.mjs"),
    'export default { output: "standalone", serverExternalPackages: ["jazz-napi"], typescript: { ignoreBuildErrors: true } };\n',
  );
  const app = { format: 1, tables: { notes: { columns: { body: "string" } } } };
  writeFileSync(join(root, "jazz.app.json"), JSON.stringify(app));
  writeFileSync(
    join(root, "jazz.permissions.json"),
    JSON.stringify({ format: 1, tables: { notes: { read: "true", insert: "true" } } }),
  );
  const napi = createRequire(join(packageDir, "package.json"))("jazz-napi");
  writeFileSync(join(root, "jazz.generated.ts"), napi.generate("ts", JSON.stringify(app)));
  mkdirSync(join(root, "app", "jazz"), { recursive: true });
  writeFileSync(
    join(root, "app", "layout.js"),
    "export default function Root({ children }) { return children; }\n",
  );
  // One Jazz for both routes: /jazz (below) and everything under it, the
  // Inspector's page and assets included (app/jazz/[...path]).
  writeFileSync(
    join(root, "jazz.server.ts"),
    `import { createJazz, memory } from "jazz-tools/backend";
import { app } from "./jazz.generated";
import permissions from "./jazz.permissions.json";

declare global {
  var __traceJazz: ReturnType<typeof createJazz> | undefined;
}
export const jazz = (globalThis.__traceJazz ??= createJazz({ app, permissions, store: memory() }));
export { app, permissions };
`,
  );
  mkdirSync(join(root, "app", "jazz", "[...path]"), { recursive: true });
  writeFileSync(
    join(root, "app", "jazz", "[...path]", "route.ts"),
    `import { jazz } from "../../../jazz.server";

export const dynamic = "force-dynamic";
export const { GET, POST, DELETE } = jazz.next();
`,
  );
  writeFileSync(
    join(root, "app", "jazz", "route.ts"),
    `import { jazz, app } from "../../jazz.server";

export const dynamic = "force-dynamic";

export async function GET() {
  try {
    await jazz.ready();
    const client = await jazz.createClient();
    try {
      const { value } = client.db.insert(app.notes, { body: "traced" });
      return Response.json({ ok: true, body: value.body });
    } finally {
      await client.close();
    }
  } catch (error) {
    return Response.json({ ok: false, error: String(error) }, { status: 503 });
  }
}
`,
  );
}

async function get(url, deadline, read = (response) => response.json()) {
  for (;;) {
    try {
      const response = await fetch(url);
      return {
        status: response.status,
        type: response.headers.get("content-type"),
        encoding: response.headers.get("content-encoding"),
        body: await read(response),
      };
    } catch (error) {
      if (Date.now() > deadline) throw error;
      await new Promise((resolve) => setTimeout(resolve, 250));
    }
  }
}

test(
  "a Next.js createJazz route serves from only its traced files (pnpm, Turbopack, standalone)",
  { timeout: 900_000 },
  async () => {
    const root = mkdtempSync(join(tmpdir(), "jazz-next-trace-"));
    const packs = join(root, "packs");
    const project = join(root, "app");
    mkdirSync(packs);
    mkdirSync(project);
    try {
      const tarballs = {
        tools: withInspectorUi(pack(packageDir, packs), packs),
        ...packNativePair(packs),
        wasm: pack(join(repo, "crates", "jazz-wasm"), packs),
      };
      consumerApp(project, tarballs);
      try {
        run("pnpm", ["install", "--prefer-offline"], project);
      } catch (error) {
        assert.fail(
          `pnpm install of the consumer app failed:\n${error.stdout ?? ""}${error.stderr ?? error}`,
        );
      }
      run(
        process.execPath,
        [join(project, "node_modules", "next", "dist", "bin", "next"), "build"],
        project,
      );

      // Vercel's file set: the standalone copy, with nothing else to fall back on.
      const deployed = join(root, "deployed");
      cpSync(join(project, ".next", "standalone"), deployed, {
        recursive: true,
        verbatimSymlinks: true,
      });
      // A backend route never loads a WASM build (it runs on jazz-napi), and
      // the Inspector serves its own from inspector-ui-files' modules. Any
      // .wasm here was traced by mistake: Turbopack reading a dynamic import
      // as "every file in this directory" shipped the overlay's two builds.
      const shippedWasm = [];
      for (const entry of readdirSync(deployed, { recursive: true, withFileTypes: true }))
        if (entry.isFile() && entry.name.endsWith(".wasm"))
          shippedWasm.push(relative(deployed, join(entry.parentPath, entry.name)));
      assert.deepEqual(shippedWasm, [], "the standalone build ships WASM a backend never loads");
      renameSync(join(project, "node_modules"), join(project, "node_modules.hidden"));
      const port = 7800 + Math.floor(Math.random() * 100);
      const server = spawn(process.execPath, [join(deployed, "server.js")], {
        cwd: deployed,
        env: { ...consumerEnv, PORT: String(port), HOSTNAME: "127.0.0.1" },
        stdio: "pipe",
      });
      let output = "";
      server.stdout.on("data", (chunk) => (output += chunk));
      server.stderr.on("data", (chunk) => (output += chunk));
      try {
        const { status, body } = await get(`http://127.0.0.1:${port}/jazz`, Date.now() + 60_000);
        assert.equal(
          status,
          200,
          `the route answered ${status} from its traced files: ${JSON.stringify(body)}\n${output}`,
        );
        assert.deepEqual(body, { ok: true, body: "traced" });

        // The Inspector, from the same traced files: its page, and the one WASM
        // build its overlay loads (gzipped, see packages/inspector/embedded-build.ts),
        // served from inspector-ui-files' modules.
        const text = (response) => response.text();
        const page = await get(`http://127.0.0.1:${port}/jazz/inspect/`, Date.now() + 10_000, text);
        assert.equal(page.status, 200, `the Inspector page answered ${page.status}\n${output}`);
        assert.match(page.body, /<script/);
        // The asset names, from the installed package (the build bundles it).
        const { INSPECTOR_UI_FILES } = await import(
          pathToFileURL(
            join(
              project,
              "node_modules.hidden",
              "jazz-tools",
              "dist",
              "backend",
              "inspector-ui-files.js",
            ),
          ).href
        );
        const runtimes = Object.keys(INSPECTOR_UI_FILES ?? {}).filter((path) =>
          /\.(wasm|gz)$/.test(path),
        );
        assert.equal(runtimes.length, 1, `the Inspector carries one WASM build: ${runtimes}`);
        assert.match(runtimes[0], /^assets\/jazz_wasm_plain_bg-[^/]+\.gz$/);
        const [path] = runtimes;
        const asset = await get(
          `http://127.0.0.1:${port}/jazz/inspect/${path}`,
          Date.now() + 10_000,
          async (response) => Buffer.from(await response.arrayBuffer()),
        );
        assert.equal(asset.status, 200, `${path} answered ${asset.status}\n${output}`);
        assert.equal(asset.type, "application/gzip", path);
        assert.equal(asset.encoding, null, "the overlay unzips it, not the browser");
        const wasm = gunzipSync(asset.body);
        assert.equal(wasm.subarray(0, 4).toString("latin1"), "\0asm", path);
        assert.ok(wasm.byteLength > 1_000_000, `${path} is ${wasm.byteLength} bytes`);
      } finally {
        server.kill();
      }
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  },
);
