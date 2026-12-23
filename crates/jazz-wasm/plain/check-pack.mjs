// Fail unless `npm pack` puts the plain build (`jazz-wasm/plain`, without
// end-to-end encryption) in the jazz-wasm tarball: run after the plain build.
// wasm-pack writes a `.gitignore` of `*` into its output directory, which npm
// honours there; the plain build's seal deletes it, and this check keeps it
// that way.
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("..", import.meta.url));
const [packed] = JSON.parse(
  execFileSync("npm", ["pack", "--dry-run", "--json", "--ignore-scripts"], {
    cwd: root,
    encoding: "utf8",
  }),
);
const files = new Set(packed.files.map((file) => file.path));
const required = [
  "plain/pkg/jazz_wasm_plain.js",
  "plain/pkg/jazz_wasm_plain.d.ts",
  "plain/pkg/jazz_wasm_plain_bg.wasm",
];
const missing = required.filter((file) => !files.has(file));
if (missing.length > 0) {
  console.error(`the jazz-wasm tarball lacks: ${missing.join(", ")}`);
  process.exit(1);
}
// It is the plain build: the encryption runtime is not in it.
const glue = readFileSync(`${root}/plain/pkg/jazz_wasm_plain.js`, "utf8");
if (glue.includes("EncryptionRuntime")) {
  console.error("plain/pkg/jazz_wasm_plain.js has EncryptionRuntime: is it the full build?");
  process.exit(1);
}
console.log(`jazz-wasm tarball: ${required.join(", ")} present`);
