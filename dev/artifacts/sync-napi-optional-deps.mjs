#!/usr/bin/env node
// List every staged platform package (crates/jazz-napi/npm/*) in jazz-napi's
// optionalDependencies, at jazz-napi's own version. Run it after
// `napi version`, before jazz-napi is packed.
import { readdirSync, readFileSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const readJson = (path) => JSON.parse(readFileSync(path, "utf8"));

export function syncNapiOptionalDeps(root) {
  const napiRoot = join(root, "crates/jazz-napi");
  const manifestPath = join(napiRoot, "package.json");
  const manifest = readJson(manifestPath);
  const names = readdirSync(join(napiRoot, "npm"), { withFileTypes: true })
    .filter((entry) => entry.isDirectory())
    .map((entry) => readJson(join(napiRoot, "npm", entry.name, "package.json")).name)
    .sort((a, b) => a.localeCompare(b));
  manifest.optionalDependencies = Object.fromEntries(names.map((name) => [name, manifest.version]));
  writeFileSync(manifestPath, `${JSON.stringify(manifest, null, 2)}\n`);
}

if (process.argv[1] === fileURLToPath(import.meta.url))
  syncNapiOptionalDeps(resolve(import.meta.dirname, "../.."));
