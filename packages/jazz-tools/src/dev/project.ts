/**
 * The CLI's work on an app: `generate [--check] [--force]` loads the app's
 * TS (schema.ts, its permissions and migrations/), writes `jazz.app.json`
 * and `jazz.permissions.json` through the Rust writer, and (re)generates the
 * bindings of each language the app is written in; `migrations create`
 * writes a migration stub and snapshot to migrations/. The bindings come
 * from crates/jazz-codegen's `project` through jazz-napi, the same code as
 * the `jazz-tools` binary. Node only.
 */
import { existsSync } from "node:fs";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { join, relative } from "node:path";
import { APP_FILE, PERMISSIONS_FILE, readAppProject } from "./app-files.js";
import {
  compileApp,
  generateForDir,
  loadAppFiles,
  verifyGenerated,
  writeAppFiles,
} from "./codegen-napi.js";
import type { DeploymentBody } from "./catalogue-api.js";
import { permissionCoverageWarnings } from "./catalogue.js";
import type { LocalMigrationGraph } from "./migration-graph.js";
import {
  loadTsApp,
  migrationsTooling,
  MIGRATIONS_DIR,
  withTsLocation,
  type LoadModule,
  type TsApp,
} from "./ts-project.js";

export interface GenerateOptions {
  /** The project directory (schema.ts in it, ./src or ./src/lib). */
  cwd: string;
  /** Write nothing; fail if the files or bindings aren't what generate would write. */
  check?: boolean;
  /** Overwrite a jazz.app.json or jazz.permissions.json edited by hand. */
  force?: boolean;
  /** The bindings' languages (`--lang`); by default each the app's files name. */
  lang?: string[];
  /**
   * `--effect-schema`: write Effect Schemas for the app's rows,
   * jazz.effect.generated.ts, beside jazz.generated.ts (with `check`,
   * require them). Once the file is there, generate keeps it current and
   * `check` checks it without this.
   */
  effectSchema?: boolean;
  /** Tests: load TS modules another way. */
  loadModule?: LoadModule;
}

export interface GenerateResult {
  dir: string;
  /** Whether jazz.app.json or jazz.permissions.json was (re)written. */
  wroteFiles: boolean;
  /** Whether any bindings file was (re)written. */
  wrote: boolean;
  /** The bindings files, relative to `dir`: one per language the app is written in, and jazz.effect.generated.ts when there is one. */
  bindings: string[];
  warnings: string[];
}

/** Who `$generated` names as the files' writer. */
const GENERATED_BY = "jazz-tools generate from schema.ts — edit the TypeScript, not this file";

function shown(dir: string, file: string): string {
  return relative(process.cwd(), join(dir, file)) || file;
}

/** The files the app's TS makes, as the Rust writer prints them. */
async function writtenFiles(app: TsApp): Promise<{ app: string; permissions: string }> {
  try {
    return await writeAppFiles(
      `${JSON.stringify(app.app, null, 2)}\n`,
      `${JSON.stringify(app.permissions, null, 2)}\n`,
      { generated: { by: GENERATED_BY } },
    );
  } catch (error) {
    throw await withTsLocation(error, app);
  }
}

/** Tables users can't reach at all, from what a backend would publish. */
async function coverageWarnings(app: string, permissions: string): Promise<string[]> {
  const files = (await loadAppFiles(app, permissions)) as { deployment: DeploymentBody };
  return permissionCoverageWarnings(files.deployment);
}

/**
 * `jazz-tools generate`: load the app's TS, write `jazz.app.json` and
 * `jazz.permissions.json` (refusing to overwrite a file edited by hand
 * unless `force`), then regenerate the bindings of every language the app
 * is written in. With `check`, compare instead and write nothing. Refuses a
 * schema edited without `migrations create` before it touches the
 * bindings: they hold the only copy of the previous version.
 */
export async function generateApp(options: GenerateOptions): Promise<GenerateResult> {
  const app = await loadTsApp(options.cwd, { loadModule: options.loadModule });
  const startsOn = await newAppSystemPolicies(app);
  if (startsOn !== undefined)
    app.app.encryption = { ...app.app.encryption, systemPolicies: startsOn };
  await refuseOlderSystemPolicies(app);
  const files = await writtenFiles(app);
  const warnings = [...app.warnings, ...(await coverageWarnings(files.app, files.permissions))];
  const targets: [string, string][] = [
    [APP_FILE, files.app],
    [PERMISSIONS_FILE, files.permissions],
  ];
  // Every check runs before anything is written.
  const stale: { file: string; text: string; previous: string | null }[] = [];
  for (const [file, text] of targets) {
    const path = join(app.dir, file);
    const existing = existsSync(path) ? await readFile(path, "utf8") : null;
    if (existing !== null && sameJson(existing, text)) continue;
    stale.push({ file, text, previous: existing });
    if (options.check || existing === null || options.force) continue;
    const marker = await verifyGenerated(existing);
    if (marker === "mismatch")
      throw new Error(
        `${shown(app.dir, file)} was edited by hand since it was generated: it is generated from your TS, so edit schema.ts instead. ` +
          "Run `jazz-tools generate --force` to overwrite it.",
      );
    if (marker === "none")
      throw new Error(
        `${shown(app.dir, file)} was not written by \`jazz-tools generate\` (it has no \`$generated\` marker) and differs from what your TS makes. ` +
          "Run `jazz-tools generate --force` to replace it.",
      );
  }
  if (options.check && stale.length > 0) {
    throw Object.assign(
      new Error(
        `${stale.map(({ file }) => shown(app.dir, file)).join(" and ")} ${stale.length === 1 ? "is" : "are"} out of date with the app's TS: run \`jazz-tools generate\` and commit the result.`,
      ),
      { code: "JAZZ_FILES_STALE" },
    );
  }
  const bindingsOptions = {
    fallback: "ts",
    ...(options.lang?.length ? { lang: options.lang } : {}),
    ...(options.effectSchema ? { effectSchema: true } : {}),
  };
  if (options.check) {
    // Running the npm CLI says the app is a Node one, unless the directory
    // names another language (a Package.swift, go.mod, …).
    const outcome = await generateForDir(app.dir, { ...bindingsOptions, check: true });
    return {
      dir: app.dir,
      wroteFiles: false,
      wrote: false,
      bindings: [...outcome.current, ...outcome.written],
      warnings: [...outcome.warnings, ...warnings],
    };
  }
  // The bindings are checked against the new jazz.app.json (a schema edited
  // without `migrations create` is refused there), so it is written first;
  // if the bindings refuse, both files go back to what they were.
  let outcome: Awaited<ReturnType<typeof generateForDir>>;
  let policiesFile: string | undefined;
  // Said once, when jazz.app.json goes back.
  if (app.back && stale.some(({ file }) => file === APP_FILE)) warnings.push(app.back);
  try {
    for (const { file, text } of stale) await writeFile(join(app.dir, file), text);
    outcome = await generateForDir(app.dir, { ...bindingsOptions, check: false });
    if (startsOn !== undefined) policiesFile = await writeSystemPolicies(app, startsOn);
    await ensureFirstSnapshot(app, options.loadModule);
  } catch (error) {
    for (const { file, previous } of stale) {
      const path = join(app.dir, file);
      if (previous === null) await rm(path, { force: true });
      else await writeFile(path, previous);
    }
    if (policiesFile) await rm(policiesFile, { force: true });
    throw error;
  }
  return {
    dir: app.dir,
    wroteFiles: stale.length > 0,
    wrote: outcome.written.length > 0,
    bindings: [...outcome.current, ...outcome.written],
    warnings: [...outcome.warnings, ...warnings],
  };
}

/**
 * The system policies version a brand-new encrypted app starts on: the
 * newest, when it has no `jazz.app.json`, no snapshots and no
 * `migrations/system-policies.ts` yet. A new app has no rows to keep
 * compatible with older clients, so it starts where `migrations create`
 * would move it. An app that already has a `jazz.app.json` is never new,
 * even with its `migrations/` missing (deleted, or left out of a checkout):
 * only `migrations create` moves it. Undefined: the app keeps the version it
 * records.
 */
async function newAppSystemPolicies(app: TsApp): Promise<number | undefined> {
  if (existsSync(join(app.dir, APP_FILE))) return undefined;
  const tooling = await migrationsTooling();
  const migrationsDir = join(app.dir, MIGRATIONS_DIR);
  if (existsSync(join(migrationsDir, tooling.SYSTEM_POLICIES_FILE))) return undefined;
  if ((await tooling.listSnapshots(migrationsDir)).length > 0) return undefined;
  if (Object.keys(tooling.encryptionEntries(app.app.tables as never)).length === 0)
    return undefined;
  const latest = await tooling.latestSystemPolicies();
  return latest > 1 ? latest : undefined;
}

/** Writes `migrations/system-policies.ts` for `version`, returning its path. */
async function writeSystemPolicies(app: TsApp, version: number): Promise<string> {
  const tooling = await migrationsTooling();
  const migrationsDir = join(app.dir, MIGRATIONS_DIR);
  const path = join(migrationsDir, tooling.SYSTEM_POLICIES_FILE);
  await mkdir(migrationsDir, { recursive: true });
  await writeFile(path, tooling.systemPoliciesText(version));
  return path;
}

/** The system policies version an app file names: 1, the first release's, when it names none. */
function systemPoliciesOf(app: { encryption?: Record<string, unknown> } | undefined): number {
  const version = app?.encryption?.systemPolicies;
  return typeof version === "number" && Number.isInteger(version) && version >= 1 ? version : 1;
}

/**
 * Refuses, even with `--force` or `--check`, to replace a `jazz.app.json` on
 * a later system policies version than the app's TS gives: an app never
 * moves back, and the server refuses a deploy that would. This happens when
 * `migrations/system-policies.ts`, the only record of a `schema.ts` app's
 * version, was deleted or edited.
 */
async function refuseOlderSystemPolicies(app: TsApp): Promise<void> {
  const path = join(app.dir, APP_FILE);
  if (!existsSync(path)) return;
  let existing: { encryption?: Record<string, unknown> } | undefined;
  try {
    existing = JSON.parse(await readFile(path, "utf8"));
  } catch {
    return;
  }
  const before = systemPoliciesOf(existing);
  const after = systemPoliciesOf(app.app);
  if (after >= before) return;
  const { SYSTEM_POLICIES_FILE } = await migrationsTooling();
  const marker = `migrations/${SYSTEM_POLICIES_FILE}`;
  const found = existsSync(join(app.dir, MIGRATIONS_DIR, SYSTEM_POLICIES_FILE))
    ? `${marker} records version ${after}`
    : `${marker} is missing`;
  throw Object.assign(
    new Error(
      `${shown(app.dir, APP_FILE)} is on Jazz's system policies version ${before}, but ${found}, so this would move the app back to version ${after}. ` +
        `An app never moves back, and the server refuses it. Restore ${marker} from version control, or run \`jazz-tools migrations create --name <name>\` to write it again.`,
    ),
    { code: "JAZZ_SYSTEM_POLICIES_MOVED_BACK" },
  );
}

/** Whether two JSON texts hold the same value, keys in the same order (line endings and layout aside). */
function sameJson(left: string, right: string): boolean {
  try {
    return JSON.stringify(JSON.parse(left)) === JSON.stringify(JSON.parse(right));
  } catch {
    return false;
  }
}

/**
 * An app without snapshots gets one of its current schema, as alpha.64's
 * `validate` wrote it: the baseline the first `migrations create` diffs
 * against, so a schema change can always be migrated. It records no system
 * policies version: `generate` moves no existing app (`migrations create`
 * does; a brand-new one starts on the newest, {@link newAppSystemPolicies}),
 * so the app file it just wrote stays current.
 */
async function ensureFirstSnapshot(app: TsApp, loadModule?: LoadModule): Promise<void> {
  const tooling = await migrationsTooling();
  const migrationsDir = join(app.dir, MIGRATIONS_DIR);
  if ((await tooling.listSnapshots(migrationsDir)).length > 0) return;
  await tooling.createMigration({
    migrationsDir,
    currentTables: app.app.tables as Parameters<typeof tooling.createMigration>[0]["currentTables"],
    loadModule: loadModule ?? (await import("../schema-loader.js")).loadModule,
    baselineOnly: true,
  });
}

type Tooling = Awaited<ReturnType<typeof migrationsTooling>>;

export interface CreateMigrationOptions {
  cwd: string;
  /** The migration's name, recorded in its file name. */
  name: string;
  /** Tests: load TS modules another way. */
  loadModule?: LoadModule;
}

export interface CreateMigrationResult {
  dir: string;
  /**
   * Whether anything was written (false: the schema is the latest snapshot's
   * and the app is on the newest system tables and system policies).
   */
  changed: boolean;
  /** The migration stub written, if any. */
  file?: string;
  /** The snapshot written, if any. */
  snapshot?: string;
  /** What the stub leaves to resolve. */
  todos: string[];
  /** That the app moved to newer system tables or system policies. */
  note?: string;
  /** What to say when the schema is an earlier version again. */
  back?: string;
}

/**
 * The version `jazz.app.json` holds: the last one `generate` took. Undefined
 * without a file `generate` wrote: one edited by hand says nothing about the
 * app's history.
 */
async function generatedVersion(
  dir: string,
): Promise<Parameters<Tooling["createMigration"]>[0]["generated"]> {
  const path = join(dir, APP_FILE);
  if (!existsSync(path)) return undefined;
  const text = await readFile(path, "utf8");
  try {
    if ((await verifyGenerated(text)) !== "match") return undefined;
    const app = JSON.parse(text);
    // A migration without `to` leads to the current version.
    const into = ((app.migrations ?? []) as { from: string; to?: string }[]).filter(
      ({ to }) => !to,
    );
    return {
      tables: app.tables,
      systemTablesVersion: app.systemTablesVersion ?? 1,
      history: Object.keys(app.history ?? {}),
      ...(into.length === 1 ? { follows: into[0]!.from } : {}),
    };
  } catch {
    // Conflict markers, say: `generate` reports a file it can't read.
    return undefined;
  }
}

/**
 * `jazz-tools migrations create --name <name>`: when the schema differs from
 * the latest snapshot in migrations/snapshots, write its snapshot and a
 * migration stub (`m.defineMigration`) to fill in, as alpha.64 did.
 */
export async function createAppMigration(
  options: CreateMigrationOptions,
): Promise<CreateMigrationResult> {
  if (!options.name || !/^[A-Za-z0-9][A-Za-z0-9_-]*$/.test(options.name)) {
    throw new Error(
      "`jazz-tools migrations create` needs `--name <name>`: letters, digits, `-` and `_`, e.g. `--name add-due-date`.",
    );
  }
  const app = await loadTsApp(options.cwd, { loadModule: options.loadModule });
  const tooling = await migrationsTooling();
  const { loadModule } = await import("../schema-loader.js");
  const migrationsDir = join(app.dir, MIGRATIONS_DIR);
  const result = await tooling.createMigration({
    migrationsDir,
    currentTables: app.app.tables as Parameters<typeof tooling.createMigration>[0]["currentTables"],
    name: options.name,
    loadModule: options.loadModule ?? loadModule,
    generated: await generatedVersion(app.dir),
  });
  return {
    dir: app.dir,
    changed: result.changed,
    ...(result.file ? { file: join(migrationsDir, result.file) } : {}),
    ...(result.snapshot ? { snapshot: join(migrationsDir, result.snapshot) } : {}),
    todos: result.todos ?? [],
    ...(result.note ? { note: result.note } : {}),
    ...(result.back ? { back: result.back } : {}),
  };
}

/** The versions and migrations `jazz.app.json` ships, for `migrations graph`. */
export async function localMigrationGraph(cwd: string): Promise<LocalMigrationGraph> {
  const project = await readAppProject(cwd);
  const compiled = (await compileApp(project.app)) as {
    schema: {
      current: string;
      schemas: Array<{ hash: string }>;
      migrations: Array<{ fromHash: string; toHash: string }>;
    };
  };
  return {
    schemas: compiled.schema.schemas.map(({ hash }) => hash),
    migrations: compiled.schema.migrations.map(({ fromHash, toHash }) => ({ fromHash, toHash })),
    currentSchemaHash: compiled.schema.current,
  };
}
