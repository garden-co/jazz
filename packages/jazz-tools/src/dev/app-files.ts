/**
 * An app's files (SPEC 10.10): `jazz.app.json` (schema, history, migrations,
 * computed fields and transforms), `jazz.permissions.json` (backends only),
 * and the typed bindings `jazz-tools generate` generates from the first,
 * `jazz.generated.ts`, whose `source` is the hash of the file it was
 * generated from. The files are the app's only source. Node only.
 */
import { existsSync } from "node:fs";
import { readFile } from "node:fs/promises";
import { schemaSourceHash } from "./codegen-napi.js";

// Not `import … from "node:path"`: Turbopack reads `join(cwd, root)` below,
// with `cwd` only known at runtime, as a path into this module's own
// directory, and so traced all of dist/dev (the Inspector overlay's build,
// both WASM binaries) into every Next.js route that runs createJazz. It
// doesn't follow the builtin fetched this way. Node provides it, and so does
// workerd with nodejs_compat (from compatibility date 2024-09-23; this
// module's node:fs import needs 2025-09-15 there anyway). Fetched on first
// use, so importing this module runs nothing (package.json `sideEffects`),
// and where it's missing, the error says what's needed.
function nodePath(): typeof import("node:path") {
  const builtin = globalThis.process?.getBuiltinModule?.("node:path");
  if (!builtin)
    throw new Error(
      "jazz-tools needs Node's built-in modules: Node 22.18 or later, or on Cloudflare Workers the nodejs_compat flag with a compatibility_date of 2025-09-15 or later.",
    );
  return builtin;
}
const join = (...paths: string[]): string => nodePath().join(...paths);
const relative = (from: string, to: string): string => nodePath().relative(from, to);

export const APP_FILE = "jazz.app.json";
export const PERMISSIONS_FILE = "jazz.permissions.json";
export const GENERATED_FILE = "jazz.generated.ts";
export const COMPUTED_FILE = "jazz.computed.ts";

/** Where the docs explain the files and their expression grammar. */
export const APP_FILES_DOCS = "https://jazz.tools/docs/reference/app-files";

/** The code jazz-napi gives a refusal that only says the format can't express something yet. */
export const APP_FILES_UNSUPPORTED = "JAZZ_APP_FILES_UNSUPPORTED";

/** Where a project keeps its files, as the CLI looks for them: the root, ./src, ./src/lib. */
export const APP_ROOTS = [".", "src", "src/lib"];

/** The directory holding `jazz.app.json` in the project at `cwd`, if any. */
export function findAppDir(cwd: string): string | null {
  const found = APP_ROOTS.map((root) => join(cwd, root)).filter((dir) =>
    existsSync(join(dir, APP_FILE)),
  );
  if (found.length > 1) {
    throw new Error(
      `found ${APP_FILE} in both ${found.map((dir) => relative(cwd, join(dir, APP_FILE)) || APP_FILE).join(" and ")}: ` +
        "keep one, or point the command at the app with --schema-dir.",
    );
  }
  return found[0] ?? null;
}

/** An app's files as they are on disk; the permissions and bindings may be missing. */
export interface AppProject {
  dir: string;
  app: string;
  permissions: string | null;
  bindings: string | null;
}

/** Read the files of the project at `cwd`, or refuse naming what is missing. */
export async function readAppProject(cwd: string): Promise<AppProject> {
  const dir = findAppDir(cwd);
  if (!dir) {
    const legacy = APP_ROOTS.map((root) => join(cwd, root, "schema.ts")).find(existsSync);
    throw new Error(
      legacy
        ? `${relative(cwd, legacy) || legacy} is an alpha.64 schema: jazz.app.json is now the app's schema. Convert the app with \`npx jazz-tools@2.0.0-alpha.70 upgrade\`: see https://jazz.tools/docs/operating/backups-and-upgrades#upgrading-from-alpha70-to-beta0.`
        : `No ${APP_FILE} in ${cwd} (looked in ${APP_ROOTS.join(", ")}). See ${APP_FILES_DOCS}.`,
    );
  }
  const optional = (file: string) => readFile(join(dir, file), "utf8").catch(() => null);
  return {
    dir,
    app: await readFile(join(dir, APP_FILE), "utf8"),
    permissions: await optional(PERMISSIONS_FILE),
    bindings: await optional(GENERATED_FILE),
  };
}

/**
 * `createJazz`'s check of the bindings it runs with against the project's
 * `jazz.app.json`: refused when the file changed since the bindings were
 * generated. The project is `JAZZ_APP_DIR` if set, else the process's cwd. A
 * process with no `jazz.app.json` in reach (a deployed bundle, which ships
 * only the bindings) has nothing to compare and starts; outside production it
 * says so, since a dev server started elsewhere (a monorepo root) would
 * otherwise skip the check unnoticed.
 */
export async function checkRunningBindings(
  source: string,
  cwd: string = process.env.JAZZ_APP_DIR ?? process.cwd(),
  warn: (message: string) => void = console.warn,
): Promise<void> {
  const dir = findAppDir(cwd);
  if (!dir) {
    if (process.env.NODE_ENV !== "production") {
      warn(
        `jazz: no ${APP_FILE} in ${cwd} (looked in ${APP_ROOTS.join(", ")}), so createJazz can't check that ${GENERATED_FILE} is up to date. ` +
          "Set JAZZ_APP_DIR to the app's directory to check it.",
      );
    }
    return;
  }
  const app = await readFile(join(dir, APP_FILE), "utf8");
  if ((await schemaSourceHash(app)) === source) return;
  const shown = relative(cwd, join(dir, GENERATED_FILE)) || GENERATED_FILE;
  throw new Error(
    `bindings out of date: ${shown} was generated from another ${APP_FILE}. Run \`npx jazz-tools generate\` and commit the ${GENERATED_FILE} it writes.`,
  );
}
