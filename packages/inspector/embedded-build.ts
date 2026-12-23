// What the embedded build carries. An app's backend ships these files inside
// its own code (jazz-tools' dist/backend/inspector-ui), so every byte here is
// in every Cloudflare Worker and serverless function that runs `createJazz`.
//
// - The Inspector page (backend.html) reads through the backend's API and must
//   not reach a WASM build at all.
// - The overlay (embedded.html) opens an in-memory Db attached to the page's
//   broker worker. It loads the plain WASM build only, also in an app with
//   encrypted columns (the page never hands it the app's encryption), and
//   starts no worker. So the full build and the worker stay out, and the plain
//   binary is stored gzipped. The overlay unzips it: a server that did would
//   spend CPU on it, and one that sent it with `Content-Encoding` would break
//   where a host wraps the response and compresses it again.
import { readFile } from "node:fs/promises";
import { basename, dirname, join } from "node:path";
import { gzipSync } from "node:zlib";
import type { Plugin } from "vite";

const PLAIN_GLUE = "jazz_wasm_plain.js";
const PLAIN_BINARY = "jazz_wasm_plain_bg.wasm";
const FULL_GLUE = "jazz_wasm.js";
const WORKER_CONNECTION = "browser-shared-worker-connection.js";

/** Replaces the one match of `pattern`; the build fails when the code changed shape. */
function replaceOnce(code: string, pattern: RegExp, replacement: string, what: string): string {
  const matches = code.match(new RegExp(pattern, "g"))?.length ?? 0;
  if (matches !== 1)
    throw new Error(`embedded Inspector build: expected ${what} once, found it ${matches} times`);
  return code.replace(pattern, () => replacement);
}

/** Runs in the overlay, in place of the glue's `new URL("….wasm", import.meta.url)`. */
const loadGzipped = (url: string) => `(async () => {
  const response = await fetch(${url});
  if (!response.ok)
    throw new Error(
      "The Inspector could not load its runtime (HTTP " + response.status + "). " +
        "If the app was deployed since you opened this page, reload the page.",
    );
  return new Response(response.body.pipeThrough(new DecompressionStream("gzip")), {
    headers: { "Content-Type": "application/wasm" },
  });
})()`;

export function embeddedInspectorFiles(): Plugin {
  return {
    name: "jazz-embedded-inspector-files",
    apply: "build",
    // Before Vite turns the URLs below into assets and worker chunks.
    enforce: "pre",
    async transform(code, id) {
      const path = id.split("?")[0]!;
      switch (basename(path)) {
        case FULL_GLUE:
          return {
            code: `throw new Error("The embedded Inspector carries only the plain WASM build");`,
            map: null,
          };
        case PLAIN_GLUE: {
          const binary = await readFile(join(dirname(path), PLAIN_BINARY));
          const asset = this.emitFile({
            type: "asset",
            name: "jazz_wasm_plain_bg.gz",
            source: gzipSync(binary, { level: 9 }),
          });
          return {
            code: replaceOnce(
              code,
              /new URL\(["']jazz_wasm_plain_bg\.wasm["'],\s*import\.meta\.url\)/,
              loadGzipped(`import.meta.ROLLUP_FILE_URL_${asset}`),
              "the plain WASM glue's binary URL",
            ),
            map: null,
          };
        }
        case WORKER_CONNECTION:
          return {
            code: replaceOnce(
              code,
              /new SharedWorker\(\s*new URL\(["']\.\.\/\.\.\/worker\/jazz-broker-worker\.js["'],\s*import\.meta\.url\),/,
              `((..._options) => { throw new Error("The embedded Inspector attaches to its page's worker and starts none"); })(`,
              "the broker worker's construction",
            ),
            map: null,
          };
      }
    },
    generateBundle(_options, bundle) {
      const files = Object.keys(bundle);
      const unexpected = files.filter((file) => /\.wasm$|broker-worker/.test(file));
      if (unexpected.length)
        this.error(`the embedded Inspector must not carry ${unexpected.join(", ")}`);
      if (files.filter((file) => /jazz_wasm_plain_bg-[^/]+\.gz$/.test(file)).length !== 1)
        this.error("the embedded Inspector must carry the gzipped plain WASM build once");

      const page = Object.values(bundle).find(
        (file) => file.type === "chunk" && file.isEntry && file.name === "backend",
      );
      if (!page) this.error("the embedded Inspector has no backend page");
      const reached = new Set<string>();
      const visit = (file: string) => {
        if (reached.has(file)) return;
        reached.add(file);
        const chunk = bundle[file];
        if (chunk?.type !== "chunk") return;
        const glue = chunk.moduleIds.find((id) => /jazz_wasm[a-z_]*\.js/.test(basename(id)));
        if (glue)
          this.error(`the Inspector page (backend.html) must not reach WASM; it reaches ${glue}`);
        for (const next of [...chunk.imports, ...chunk.dynamicImports]) visit(next);
      };
      visit(page.fileName);
    },
  };
}
