// A Vite production build of a local-first app ships the broker worker once:
// the worker Vite builds from `new SharedWorker(new URL(...))`. Jazz used to
// name the published worker with a second `new URL(literal, import.meta.url)`,
// and Vite copied the whole unminified file into every app's build output as
// an asset that no page ever loaded (174 KB gzip).
//
// Jazz ships two Wasm builds, the full one and a smaller one without
// end-to-end encryption, and picks one from the app's schema. The build output
// holds both binaries; a browser running the app fetches only its own, in the
// page and in the worker.
import test from "node:test";
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { createServer as createNetServer } from "node:net";
import {
  cpSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const packageDir =
  process.env.JAZZ_VITE_CONSUMER_DIR ?? fileURLToPath(new URL("..", import.meta.url));
const require = createRequire(join(packageDir, "package.json"));

/** A project that depends on jazz-tools the way an npm install lays it out. */
function createConsumerProject(main = defaultMain) {
  const root = mkdtempSync(join(tmpdir(), "jazz-vite-build-"));
  writeFileSync(
    join(root, "package.json"),
    JSON.stringify({ name: "vite-build-consumer", private: true, type: "module" }),
  );
  writeFileSync(
    join(root, "index.html"),
    '<!doctype html><html><body><script type="module" src="/src/main.js"></script></body></html>',
  );
  mkdirSync(join(root, "src"));
  writeFileSync(join(root, "src/main.js"), main);
  const modules = join(root, "node_modules");
  const installed = join(modules, "jazz-tools");
  mkdirSync(installed, { recursive: true });
  cpSync(join(packageDir, "package.json"), join(installed, "package.json"));
  cpSync(join(packageDir, "dist"), join(installed, "dist"), { recursive: true });
  const ownModules = join(packageDir, "node_modules");
  for (const entry of readdirSync(ownModules)) {
    if (entry === ".bin" || entry === "jazz-tools" || entry.startsWith(".")) continue;
    if (!existsSync(join(modules, entry)))
      symlinkSync(join(ownModules, entry), join(modules, entry));
  }
  return root;
}

const defaultMain = `import * as localFirst from "jazz-tools/local-first";
import { createJazzClient } from "jazz-tools/client";
window.__jazz = createJazzClient({ serverUrl: null, client: async () => localFirst });
`;

function filesUnder(dir) {
  return readdirSync(dir, { withFileTypes: true, recursive: true })
    .filter((entry) => entry.isFile())
    .map((entry) => join(entry.parentPath, entry.name));
}

test("vite build emits the broker worker once", async (t) => {
  const { build } = await import(pathToFileURL(require.resolve("vite")).href);
  const root = createConsumerProject();
  t.after(() => rmSync(root, { recursive: true, force: true }));
  await build({ root, configFile: false, logLevel: "silent", build: { outDir: "dist" } });

  const workers = filesUnder(join(root, "dist")).filter((path) =>
    /jazz-broker-worker[^/]*\.js$/.test(path),
  );
  assert.equal(workers.length, 1, `broker worker files in the build: ${workers.join(", ")}`);
  // The one that remains is the worker Vite built: it runs the broker.
  assert.match(readFileSync(workers[0], "utf8"), /onconnect/);
});

/** A port nothing listens on: Vite treats `port: 0` as its default. */
async function freePort() {
  const probe = createNetServer();
  await new Promise((resolve, reject) => {
    probe.once("error", reject);
    probe.listen(0, "127.0.0.1", resolve);
  });
  const { port } = probe.address();
  await new Promise((resolve) => probe.close(resolve));
  return port;
}

/**
 * Build an app whose schema is `fixture` (a generated bindings file), serve
 * the build, run `script` in a browser, and return its result and every Wasm
 * file the page and its worker fetched.
 */
async function runBuiltApp(t, fixture, script) {
  const { build, preview } = await import(pathToFileURL(require.resolve("vite")).href);
  const root = createConsumerProject(`import * as localFirst from "jazz-tools/local-first";
import { createJazzClient } from "jazz-tools/client";
import { app } from "./app.ts";
window.__jazzResult = (async () => {
  ${script}
})().catch((error) => ({ error: String(error?.name) + ": " + String(error?.message) }));
`);
  t.after(() => rmSync(root, { recursive: true, force: true }));
  cpSync(fileURLToPath(new URL(`../tests/${fixture}`, import.meta.url)), join(root, "src/app.ts"));
  await build({ root, configFile: false, logLevel: "silent", build: { outDir: "dist" } });
  const builtWasm = filesUnder(join(root, "dist"))
    .filter((path) => path.endsWith(".wasm"))
    .map((path) => path.split("/").pop());

  // Every request reaches this server: the page's and the SharedWorker's.
  const fetchedWasm = [];
  const server = await preview({
    root,
    configFile: false,
    logLevel: "silent",
    build: { outDir: "dist" },
    preview: { host: "127.0.0.1", port: await freePort(), strictPort: true },
    plugins: [
      {
        name: "log-wasm-requests",
        configurePreviewServer(server) {
          server.middlewares.use((request, _response, next) => {
            const path = (request.url ?? "").split("?")[0];
            if (path.endsWith(".wasm")) fetchedWasm.push(path.split("/").pop());
            next();
          });
        },
      },
    ],
  });
  t.after(() => server.close());
  const { chromium } = require("playwright");
  const browser = await chromium.launch();
  t.after(() => browser.close());
  const page = await browser.newPage();
  await page.goto(server.resolvedUrls.local[0]);
  const result = await page.evaluate(() => window.__jazzResult);
  return { result, builtWasm, fetchedWasm };
}

const isPlainWasm = (file) => /^jazz_wasm_plain_bg[^/]*\.wasm$/.test(file);
const isFullWasm = (file) => /^jazz_wasm_bg[^/]*\.wasm$/.test(file);

test("a plain app fetches only the Wasm build without encryption", async (t) => {
  const { result, builtWasm, fetchedWasm } = await runBuiltApp(
    t,
    "typed-app/apps/thin/jazz.generated.ts",
    `const session = await createJazzClient({ serverUrl: null, client: async () => localFirst, localFirst: "now" });
  const db = session.getSnapshot().client.db;
  await db.insert(app.documents, { branch: "main", title: "built by vite" }).wait({ tier: "local" });
  const rows = await db.all(app.documents);
  return { localFirst: db.isLocalFirst(), titles: rows.map((row) => row.title) };`,
  );
  assert.deepEqual(result, { localFirst: true, titles: ["built by vite"] });
  // The build output holds both binaries.
  assert.ok(builtWasm.some(isPlainWasm) && builtWasm.some(isFullWasm), builtWasm.join(", "));
  assert.ok(fetchedWasm.length > 0, "no Wasm was fetched");
  assert.ok(fetchedWasm.every(isPlainWasm), `fetched: ${fetchedWasm.join(", ")}`);
});

test("an app with end-to-end encryption fetches only the full Wasm build", async (t) => {
  const { result, fetchedWasm } = await runBuiltApp(
    t,
    "fixtures/encrypted/jazz.generated.ts",
    `const session = await createJazzClient({ serverUrl: null, client: async () => localFirst, localFirst: "now", encryption: { app } });
  const snapshot = session.getSnapshot();
  return { status: snapshot.status, localFirst: snapshot.client.db.isLocalFirst() };`,
  );
  assert.deepEqual(result, { status: "ready", localFirst: true });
  assert.ok(fetchedWasm.length > 0, "no Wasm was fetched");
  assert.ok(fetchedWasm.every(isFullWasm), `fetched: ${fetchedWasm.join(", ")}`);
});
