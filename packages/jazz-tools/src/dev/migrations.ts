import { appendsEnumVariants } from "../encryption/sealed-enum.js";
import { hasSystemTables, SYSTEM_PREFIX } from "../encryption/table-names.js";
import { mkdir, readdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { structuralBigInt } from "../runtime/structural-values.js";
import {
  isDefinedMigration,
  witnessColumns,
  type DefinedMigration,
  type ReadableMigrationSteps,
} from "../migrations.js";
import { isDefinedTable } from "../schema-dsl/table.js";
import {
  readableColumn,
  readableSharding,
  type ReadableJson,
  type ReadableTable,
} from "../schema-dsl/readable-app.js";
import { compileApp } from "./codegen-napi.js";
import { publishMigrationFiles } from "./migration-publication.js";

/** The jazz-napi functions this module calls, on schemas in the engine's JSON form (`{ "tables": … }`). */
async function jazzNapi(): Promise<{
  schemaHash(engineSchemaJson: string): string;
  schemaNeedsNewVersion(fromJson: string, toJson: string): boolean;
  schemasAreCompatible(leftJson: string, rightJson: string): boolean;
  migrationDiff(fromJson: string, toJson: string): string;
  versionTables(engineSchemaJson: string): string;
  checkEncryptionMigration(fromJson: string, toJson: string): void;
  latestSystemPolicies(): number;
  latestSystemTablesVersion(): number;
  systemTablesVersion(engineSchemaJson: string): number | null;
}> {
  // A specifier bundlers can't follow: this module is Node tooling only.
  const specifier = "jazz-napi";
  return import(/* @vite-ignore */ specifier);
}

/** The engine's hash of a schema in its JSON form (`{ "tables": … }`), through jazz-napi. */
async function schemaHashOf(engineSchemaJson: string): Promise<string> {
  return (await jazzNapi()).schemaHash(engineSchemaJson);
}
import type {
  ColumnDescriptor,
  ColumnType as WasmColumnType,
  WasmSchema,
  Value,
} from "../drivers/types.js";
import { shortSchemaHash } from "./schema-utils.js";

function pickWitnessSchema(schema: WasmSchema, tableNames: readonly string[]): WasmSchema {
  const visited = new Set(tableNames);
  for (const tableName of visited) {
    const table = schema[tableName];
    for (const column of table?.columns ?? []) {
      if (column.references) visited.add(column.references);
    }
    for (const relation of Object.values(table?.relations ?? {})) visited.add(relation.table);
  }
  const uniqueTableNames = [...visited];
  return Object.fromEntries(
    uniqueTableNames
      .filter((tableName) => schema[tableName])
      .map((tableName) => [tableName, schema[tableName]!]),
  );
}

function indentBlock(text: string, indent: number): string {
  const prefix = " ".repeat(indent);
  return text
    .split("\n")
    .map((line) => (line.length === 0 ? line : `${prefix}${line}`))
    .join("\n");
}

// JSON.parse preserves own "__proto__" keys that object-literal syntax reinterprets.
function jsonSchemaExpression(schema: unknown): string {
  return `JSON.parse(${JSON.stringify(JSON.stringify(schema))})`;
}

function baseBuilderExpression(columnType: WasmColumnType): string {
  switch (columnType.type) {
    case "Text":
      return "s.string()";
    case "Boolean":
      return "s.boolean()";
    case "Integer":
      return "s.int()";
    case "Double":
      return "s.float()";
    case "Timestamp":
      return "s.timestamp()";
    case "Bytea":
      return "s.bytes()";
    case "Json":
      return columnType.schema ? `s.json(${jsonSchemaExpression(columnType.schema)})` : "s.json()";
    case "Enum":
      return `s.enum(${columnType.variants.map((variant) => JSON.stringify(variant)).join(", ")})`;
    case "Uuid":
      return "s.uuid()";
    case "Array":
      return `s.array(${baseBuilderExpression(columnType.element)})`;
    case "BigInt":
      return "s.bigint()";
    case "Row":
      throw new Error("Migration stub generation does not yet support row-valued columns.");
  }
}

// Render stored values directly: JSON is already serialized text, timestamps are
// milliseconds, and bigint/bytes need JavaScript constructors rather than JSON.
function defaultExpression(value: Value): string {
  switch (value.type) {
    case "Null":
      return "null";
    case "Text":
    case "Uuid":
      return JSON.stringify(value.value);
    case "Boolean":
      return value.value ? "true" : "false";
    case "BigInt":
      return `${structuralBigInt(value.value)}n`;
    case "Integer":
    case "Double":
      return Object.is(value.value, -0) ? "-0" : String(Number(value.value));
    case "Timestamp": {
      const milliseconds = Number(value.value);
      if (!Object.is(new Date(milliseconds).getTime(), milliseconds)) {
        throw new Error(
          "Cannot render migration timestamp default exactly as a Date; use whole milliseconds within the JavaScript Date range.",
        );
      }
      return `new Date(${milliseconds})`;
    }
    case "Bytea":
      return `new Uint8Array([${Array.from(new Uint8Array(value.value)).join(", ")}])`;
    case "Array":
      return `[${value.value.map(defaultExpression).join(", ")}]`;
    default:
      throw new Error(`Migration stub generation does not yet support ${value.type} defaults.`);
  }
}

function builderExpressionForColumn(column: ColumnDescriptor): string {
  const base = baseBuilderExpression(column.column_type);
  const optional = column.nullable ? `${base}.optional()` : base;
  const withOptional =
    column.default === undefined
      ? optional
      : `${optional}.default(${defaultExpression(column.default)})`;
  if (column.merge_strategy === "Counter") {
    return `${withOptional}.merge("counter")`;
  }
  if (column.merge_strategy === "GSet") {
    return `${withOptional}.merge("g-set")`;
  }
  if (column.merge_strategy === "Text") {
    return `${withOptional}.merge("text")`;
  }
  if (column.merge_strategy === "Markdown") {
    return `${withOptional}.merge("markdown")`;
  }
  if (column.merge_strategy === "Html") {
    return `${withOptional}.merge("html")`;
  }
  return withOptional;
}

function renderSchemaWitness(schema: WasmSchema): string {
  const tableEntries = Object.entries(schema)
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([tableName, tableSchema]) => {
      const columnLines = tableSchema.columns.map(
        (column) => `${JSON.stringify(column.name)}: ${builderExpressionForColumn(column)},`,
      );
      const relations = { ...tableSchema.relations };
      for (const column of tableSchema.columns) {
        if (
          !column.references ||
          Object.values(relations).some((r) => r.kind === "forward" && r.column === column.name)
        )
          continue;
        const alias = `${column.name}Relation`;
        if (Object.hasOwn(relations, alias) || tableSchema.columns.some((c) => c.name === alias))
          throw new Error(
            `Cannot render migration witness: relationship "${tableName}.${alias}" collides with an existing name.`,
          );
        relations[alias] = { kind: "forward", table: column.references, column: column.name };
      }
      const relationLines = Object.entries(relations).map(
        ([name, relation]) =>
          `${JSON.stringify(name)}: s.${relation.kind === "forward" ? "rel" : "reverse"}(${JSON.stringify(relation.table)}, ${JSON.stringify(relation.kind === "forward" ? relation.column : relation.relation)}),`,
      );
      const index =
        tableSchema.indexed_columns === undefined
          ? ""
          : `.indexOnly(${JSON.stringify(tableSchema.indexed_columns)})`;
      const compositeIndexes = (tableSchema.composite_indexes ?? [])
        .map((columns) => `.compositeIndex(${JSON.stringify(columns)})`)
        .join("");
      const rule = tableSchema.sharding;
      const sharding = !rule
        ? ""
        : rule.kind === "root"
          ? ".root()"
          : `.routedBy(${JSON.stringify(rule.column)})`;
      const branch =
        tableSchema.branchBy === undefined
          ? ""
          : `.branchBy(${JSON.stringify(tableSchema.branchBy)})`;
      const history =
        tableSchema.history === undefined ? "" : `.history(${JSON.stringify(tableSchema.history)})`;
      return `${JSON.stringify(tableName)}: s.table({\n${indentBlock(columnLines.join("\n"), 2)}\n}, {\n${indentBlock(relationLines.join("\n"), 2)}\n})${index}${compositeIndexes}${branch}${sharding}${history}`;
    });

  if (tableEntries.length === 0) {
    return "{}";
  }

  return `{\n${indentBlock(tableEntries.join(",\n"), 2)}\n}`;
}

/**
 * Render a migration column operation such as `m.add.string({ default: null })`.
 * `drop` operations carry their default under `backwardsDefault`.
 */
function renderColumnOperationExpression(
  operation: "add" | "drop",
  column: ColumnDescriptor,
  defaultExpression: string,
): string {
  const m = `m.${operation}`;
  const defaultEntry = `${operation === "add" ? "default" : "backwardsDefault"}: ${defaultExpression}`;
  const columnType = column.column_type;
  switch (columnType.type) {
    case "Text":
      return `${m}.string({ ${defaultEntry} })`;
    case "Boolean":
      return `${m}.boolean({ ${defaultEntry} })`;
    case "Integer":
      return `${m}.int({ ${defaultEntry} })`;
    case "Double":
      return `${m}.float({ ${defaultEntry} })`;
    case "Timestamp":
      return `${m}.timestamp({ ${defaultEntry} })`;
    case "Bytea":
      return `${m}.bytes({ ${defaultEntry} })`;
    case "Json":
      return columnType.schema
        ? `${m}.json({ ${defaultEntry}, schema: ${jsonSchemaExpression(columnType.schema)} })`
        : `${m}.json({ ${defaultEntry} })`;
    case "Enum":
      return `${m}.enum(${columnType.variants
        .map((variant) => JSON.stringify(variant))
        .join(", ")}, { ${defaultEntry} })`;
    case "Uuid":
      return column.references
        ? `${m}.ref(${JSON.stringify(column.references)}, { ${defaultEntry} })`
        : `${m}.uuid({ ${defaultEntry} })`;
    case "Array":
      return `${m}.array({ of: ${baseBuilderExpression(columnType.element)}, ${defaultEntry} })`;
    case "BigInt":
      return `${m}.bigint({ ${defaultEntry} })`;
    case "Row":
      throw new Error("Migration stub generation does not yet support row-valued columns.");
  }
}

/**
 * The TODOs a generated stub leaves where a step needs the author's value:
 * a migration file that still holds one does not reproduce its target
 * schema, so it cannot deploy.
 */
export const UNFILLED_STUB_TODO =
  /\/\/ TODO: ((?:Added|Removed)(?: required)? column "([^"]+)" (?:needs an explicit (?:default|backwardsDefault)|may be a rename of [^:]+:[^\n]*)\.)/;

/**
 * What a migration between two snapshots does, as Rust decides it
 * (jazz-napi `migrationDiff`, the diff `jazz.app.json`'s `migrations create`
 * writes too). It refuses a change no step does (a kept column's type or
 * optionality, a reference moving to another table).
 */
export interface MigrationDiff {
  createTables: string[];
  dropTables: string[];
  renameTables: { from: string; to: string }[];
  migrate: {
    table: string;
    steps: MigrationDiffStep[];
    addedVariants: { column: string; variants: string[] }[];
    /** When there are no steps or added variants: what changed instead. */
    unchangedRows: string[];
  }[];
}

export type MigrationDiffStep =
  | { step: "add"; column: string; needsDefault: boolean }
  | { step: "drop"; column: string; needsBackwardsDefault: boolean }
  | { step: "maybeRenamed"; column: string; candidates: string[] }
  | { step: "maybeRenamedAway"; column: string };

async function migrationDiff(fromSchema: WasmSchema, toSchema: WasmSchema): Promise<MigrationDiff> {
  const napi = await jazzNapi();
  return JSON.parse(
    napi.migrationDiff(
      JSON.stringify({ tables: authoredTables(fromSchema) }),
      JSON.stringify({ tables: authoredTables(toSchema) }),
    ),
  ) as MigrationDiff;
}

/**
 * `schema` without Jazz's system tables, as the Rust writer's
 * `migrations create` leaves them out: the loader adds them with the
 * encryption declarations (`__e2ee_merge_resolutions` with the first
 * encrypted text column, say), and a migration may not change them.
 */
function authoredTables(schema: WasmSchema): WasmSchema {
  return Object.fromEntries(
    Object.entries(schema).filter(([table]) => !table.startsWith(SYSTEM_PREFIX)),
  );
}

/** A table's steps as stub lines: `// TODO:` where only the author can decide. */
function renderTableSteps(
  fromTable: WasmSchema[string],
  toTable: WasmSchema[string],
  table: MigrationDiff["migrate"][number],
  /** The `to` version's encrypted columns of this table. */
  encrypted: ReadonlySet<string> = new Set(),
): string[] {
  const column = (schema: WasmSchema[string], name: string) =>
    schema.columns.find((candidate) => candidate.name === name)!;
  const fill = (descriptor: ColumnDescriptor) =>
    descriptor.default === undefined ? "null" : defaultExpression(descriptor.default);
  const lines: string[] = [];
  for (const step of table.steps) {
    const name = JSON.stringify(step.column);
    switch (step.step) {
      case "maybeRenamed": {
        const of = step.candidates.map((candidate) => JSON.stringify(candidate)).join(" or ");
        lines.push(
          `// TODO: Added column ${name} may be a rename of ${of}: to keep its values, ` +
            `give it the step m.renameFrom(${JSON.stringify(step.candidates[0])}); to start it empty, ` +
            `add it with m.add and drop the old column with m.drop.`,
        );
        break;
      }
      case "maybeRenamedAway":
        // Decided with the added column it may have been renamed to.
        break;
      case "add": {
        const descriptor = column(toTable, step.column);
        if (encrypted.has(step.column)) {
          // Stored as required bytes. The empty ciphertext is what a cell no
          // writer sealed holds: the rows stored before the column read it
          // as never written, null or the declared default. (A required
          // column without a default is refused before a stub is written.)
          lines.push(
            `// Rows stored before ${name} read it as never written: null, or its declared default.`,
            `${name}: m.add.bytes({ default: new Uint8Array() }),`,
          );
          break;
        }
        lines.push(
          step.needsDefault
            ? `// TODO: Added required column ${name} needs an explicit default.`
            : `${name}: ${renderColumnOperationExpression("add", descriptor, fill(descriptor))},`,
        );
        break;
      }
      case "drop": {
        const descriptor = column(fromTable, step.column);
        lines.push(
          step.needsBackwardsDefault
            ? `// TODO: Removed required column ${name} needs an explicit backwardsDefault.`
            : `${name}: ${renderColumnOperationExpression("drop", descriptor, fill(descriptor))},`,
        );
        break;
      }
    }
  }
  for (const { column: name, variants } of table.addedVariants) {
    lines.push(
      `// Column ${JSON.stringify(name)} gains enum variant${variants.length === 1 ? "" : "s"} ` +
        `${variants.map((variant) => JSON.stringify(variant)).join(", ")}: existing rows are ` +
        `unchanged, so it needs no step.`,
    );
  }
  if (table.unchangedRows.length > 0) {
    lines.push(`// Rows pass unchanged: only ${table.unchangedRows.join(", ")} changed.`);
  }
  return lines;
}

function renderMigrationBody(
  fromSchema: WasmSchema,
  toSchema: WasmSchema,
  diff: MigrationDiff,
  encrypted: EncryptionEntries = {},
): {
  migrateBody?: string;
  renameTablesBody?: string;
  createTablesBody?: string;
  dropTablesBody?: string;
  witnessFrom: WasmSchema;
  witnessTo: WasmSchema;
} {
  const migrated = diff.migrate.map((table) => table.table);
  const witnessFromTables = [
    ...migrated,
    ...diff.dropTables,
    ...diff.renameTables.map((rename) => rename.from),
  ];
  const witnessToTables = [
    ...migrated,
    ...diff.createTables,
    ...diff.renameTables.map((rename) => rename.to),
  ];
  // Include dependencies on both sides so unchanged referenced tables are not
  // mistaken for newly created or removed tables by the public migration DSL.
  const dependencies = new Set([
    ...Object.keys(pickWitnessSchema(fromSchema, witnessFromTables)),
    ...Object.keys(pickWitnessSchema(toSchema, witnessToTables)),
  ]);
  let count: number;
  do {
    count = dependencies.size;
    for (const name of Object.keys(pickWitnessSchema(fromSchema, [...dependencies])))
      dependencies.add(name);
    for (const name of Object.keys(pickWitnessSchema(toSchema, [...dependencies])))
      dependencies.add(name);
  } while (dependencies.size !== count);
  const witnessFrom = pickWitnessSchema(fromSchema, [...dependencies]);
  const witnessTo = pickWitnessSchema(toSchema, [...dependencies]);

  const lines: string[] = [];
  for (const table of diff.migrate) {
    lines.push(`${JSON.stringify(table.table)}: {`);
    for (const line of renderTableSteps(
      fromSchema[table.table]!,
      toSchema[table.table]!,
      table,
      encryptedColumns(encrypted, table.table),
    ))
      lines.push(`  ${line}`);
    lines.push("},");
    lines.push("");
  }
  if (
    lines.length === 0 &&
    diff.renameTables.length === 0 &&
    diff.createTables.length === 0 &&
    diff.dropTables.length === 0
  ) {
    lines.push("// TODO: No schema differences were detected.");
  }

  const tableFlags = (tables: string[]) =>
    tables.length > 0
      ? tables.map((tableName) => `${JSON.stringify(tableName)}: true,`).join("\n")
      : undefined;
  return {
    migrateBody: lines.length > 0 ? lines.join("\n").trimEnd() : undefined,
    createTablesBody: tableFlags(diff.createTables),
    dropTablesBody: tableFlags(diff.dropTables),
    renameTablesBody:
      diff.renameTables.length > 0
        ? diff.renameTables
            .map((rename) => `${rename.to}: m.renameTableFrom(${JSON.stringify(rename.from)}),`)
            .join("\n")
        : undefined,
    witnessFrom,
    witnessTo,
  };
}

function renderMigrationStub(
  input: {
    fromHash: string;
    toHash: string;
    fromSchema: WasmSchema;
    toSchema: WasmSchema;
    /** The `to` version's encryption entries, by table. */
    toEncryption?: EncryptionEntries;
  },
  diff: MigrationDiff,
): string {
  const rendered = renderMigrationBody(input.fromSchema, input.toSchema, diff, input.toEncryption);
  const sections: string[] = [];

  if (rendered.renameTablesBody) {
    sections.push(`  renameTables: {\n${indentBlock(rendered.renameTablesBody, 4)}\n  },`);
  }

  if (rendered.createTablesBody) {
    sections.push(`  createTables: {\n${indentBlock(rendered.createTablesBody, 4)}\n  },`);
  }

  if (rendered.dropTablesBody) {
    sections.push(`  dropTables: {\n${indentBlock(rendered.dropTablesBody, 4)}\n  },`);
  }

  if (rendered.migrateBody) {
    sections.push(`  migrate: {\n${indentBlock(rendered.migrateBody, 4)}\n  },`);
  }

  sections.push(`  fromHash: ${JSON.stringify(shortSchemaHash(input.fromHash))},`);
  sections.push(`  toHash: ${JSON.stringify(shortSchemaHash(input.toHash))},`);
  sections.push(`  from: ${renderSchemaWitness(rendered.witnessFrom)},`);
  sections.push(`  to: ${renderSchemaWitness(rendered.witnessTo)},`);

  return `import { schema as s, migration as m } from "jazz-tools";

export default m.defineMigration({
${sections.join("\n")}
});
`;
}

// ============================================================================
// Snapshots and history (alpha.66: TS migrations → jazz.app.json)
// ============================================================================

/** A schema version in `jazz.app.json`'s readable form: `{ tables }`. */
export interface ReadableVersion {
  tables: Record<string, ReadableTable>;
  /** Left out at 1, as `jazz.app.json` leaves it out. */
  systemTablesVersion?: number;
}

/** A `migrations` entry of `jazz.app.json` (SPEC §10.10). */
export interface ReadableMigration {
  name?: string;
  /** Absent: the current version, which the app went back to from `to`. */
  from?: string;
  /** Absent: the current version. */
  to?: string;
  createTables?: string[];
  dropTables?: string[];
  renameTables?: Record<string, string>;
  migrate?: Record<string, Record<string, ReadableJson>>;
}

/** Loads a migration file (`migrations/*.ts`) and returns its exports. */
export type ModuleLoader = (file: string) => Promise<Record<string, unknown>>;

const SNAPSHOT_FILE = /^(?:(\d{8,17}T\d{6})-)?([0-9a-f]{12})\.json$/i;
const MIGRATION_FILE = /-([0-9a-f]{12})-([0-9a-f]{12})\.ts$/i;

/**
 * A version's tables without their columns' `transform`s: a snapshot holds
 * what is stored, and the top-level `transforms` that name a column's view
 * type aren't part of a version (nor of its schema hash).
 */
function withoutTransforms(tables: Record<string, ReadableTable>): Record<string, ReadableTable> {
  return Object.fromEntries(
    Object.entries(tables).map(([name, table]) => {
      const columns = (table as { columns?: Record<string, unknown> }).columns;
      if (!columns) return [name, table];
      return [
        name,
        {
          ...table,
          columns: Object.fromEntries(
            Object.entries(columns).map(([column, spec]) => {
              if (spec && typeof spec === "object" && "transform" in spec) {
                const { transform: _transform, ...stored } = spec as Record<string, unknown>;
                return [column, stored];
              }
              return [column, spec];
            }),
          ),
        } as ReadableTable,
      ];
    }),
  );
}

/**
 * The engine schema (the snapshot's contents) and its full hash of a version
 * given in readable form, through the Rust compiler (napi `compileApp`).
 * Relations a table declares are kept on the snapshot, as .64 wrote them;
 * they are not part of the hash.
 */
export async function snapshotFromVersion(
  versionTables: Record<string, ReadableTable>,
  systemTablesVersion = 1,
): Promise<{ hash: string; schema: WasmSchema }> {
  const compiled = (await compileApp(
    JSON.stringify({
      $schema: "https://jazz.tools/schemas/jazz.app.v1.json",
      ...(systemTablesVersion > 1 ? { systemTablesVersion } : {}),
      tables: withoutTransforms(versionTables),
    }),
  )) as {
    schema: { current: string; schemas: Array<{ hash: string; schema: { tables: WasmSchema } }> };
  };
  const current = compiled.schema.schemas.find((entry) => entry.hash === compiled.schema.current);
  if (!current) throw new Error("compileApp returned no current schema");
  const schema: WasmSchema = {};
  for (const [name, table] of Object.entries(current.schema.tables)) {
    const relations = versionTables[name]?.relations as
      | Record<string, { rel?: string; column?: string; reverse?: string; relation?: string }>
      | undefined;
    schema[name] = relations
      ? {
          ...table,
          relations: Object.fromEntries(
            Object.entries(relations).map(([relation, spec]) => [
              relation,
              spec.rel !== undefined
                ? { kind: "forward" as const, table: spec.rel, column: spec.column! }
                : { kind: "reverse" as const, table: spec.reverse!, relation: spec.relation! },
            ]),
          ),
        }
      : table;
  }
  return { hash: current.hash, schema };
}

/**
 * A snapshot (engine schema) as a readable history version: columns with
 * `references`, no relations. Rust's `versionTables` (jazz-napi), the form
 * `jazz.app.json`'s writer prints a `history` version in.
 */
export async function snapshotToVersion(schema: WasmSchema): Promise<ReadableVersion> {
  const tables = (await jazzNapi()).versionTables(JSON.stringify({ tables: schema }));
  return { tables: JSON.parse(tables) as Record<string, ReadableTable> };
}

/**
 * The system tables version a snapshot's schema has (`systemTablesVersion`
 * in `jazz.app.json`): 1 without system tables, as the file omits it.
 */
export async function systemTablesVersionOf(schema: WasmSchema): Promise<number> {
  return (await jazzNapi()).systemTablesVersion(JSON.stringify({ tables: schema })) ?? 1;
}

/** A migration witness table as a readable version table (references, no relations). */
function witnessVersionTable(table: unknown): ReadableTable {
  const columns = witnessColumns(table as never);
  const entry: ReadableTable = {
    columns: Object.fromEntries(
      Object.entries(columns).map(([name, column]) => [name, readableColumn(column)]),
    ),
  };
  if (isDefinedTable(table)) {
    const indexes: ReadableJson[] = [
      ...(table.indexedColumns ?? []),
      ...(table.compositeIndexes ?? []).map((index) => [...index]),
    ];
    if (indexes.length > 0) entry.indexes = indexes;
    const sharding = readableSharding(table);
    if (sharding) entry.sharding = sharding;
    if (table.branchColumns?.length) entry.branchBy = [...table.branchColumns];
    if (table.historyRetention) entry.history = table.historyRetention;
  }
  return entry;
}

/**
 * The version on the other side of `migration`, from the version on this
 * side (`direction` "backward": from `to` to `from`): the known tables, with
 * the witness's tables, renames, created and dropped tables applied.
 */
function deriveVersion(
  known: Record<string, ReadableTable>,
  migration: DefinedMigration,
  direction: "backward" | "forward",
): Record<string, ReadableTable> {
  const steps = migration.steps;
  const out: Record<string, ReadableTable> = { ...known };
  const witness = (direction === "backward" ? migration.from : migration.to) as Record<
    string,
    unknown
  >;
  const renames = Object.entries(steps.renameTables ?? {});
  if (direction === "backward") {
    for (const table of steps.createTables ?? []) delete out[table];
    for (const [target, source] of renames) {
      if (out[target]) out[source] = out[target]!;
      delete out[target];
    }
  } else {
    for (const table of steps.dropTables ?? []) delete out[table];
    for (const [target, source] of renames) {
      if (out[source]) out[target] = out[source]!;
      delete out[source];
    }
  }
  for (const [name, table] of Object.entries(witness)) out[name] = witnessVersionTable(table);
  return Object.fromEntries(Object.entries(out).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)));
}

function unwrapDefault(value: unknown): unknown {
  let current = value;
  while (
    typeof current === "object" &&
    current !== null &&
    "default" in current &&
    !isDefinedMigration(current) &&
    Object.keys(current).length === 1
  )
    current = (current as { default: unknown }).default;
  return current;
}

interface LoadedMigrationFile {
  file: string;
  fromHash: string;
  toHash: string;
  migration: DefinedMigration;
}

async function listDir(dir: string): Promise<string[]> {
  try {
    return (await readdir(dir)).sort();
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return [];
    throw error;
  }
}

/** `migrations/*.ts`, oldest first (their names start with a timestamp), loaded. */
async function loadMigrationFiles(
  migrationsDir: string,
  loadModule: ModuleLoader,
  skipUnresolved = false,
): Promise<LoadedMigrationFile[]> {
  const out: LoadedMigrationFile[] = [];
  for (const name of await listDir(migrationsDir)) {
    if (
      !name.endsWith(".ts") ||
      name.endsWith(".d.ts") ||
      name === "index.ts" ||
      name === SYSTEM_POLICIES_FILE
    )
      continue;
    const file = join(migrationsDir, name);
    // A stub's TODOs are decisions `migrations create` left to the author:
    // a migration with one left would publish the wrong lens.
    const todos = (await readFile(file, "utf8"))
      .split("\n")
      .map((line, index) => ({ line: index + 1, match: UNFILLED_STUB_TODO.exec(line) }))
      .filter((entry) => entry.match);
    if (todos.length > 0 && skipUnresolved) continue;
    if (todos.length > 0)
      throw new Error(
        `migrations/${name} has ${todos.length} unresolved TODO${todos.length === 1 ? "" : "s"} left by \`jazz-tools migrations create\`: ` +
          todos.map(({ line, match }) => `line ${line}: ${match![1]}`).join("; ") +
          ". Write the step it asks for (e.g. `col: m.add.int({ default: 0 })`) and delete the TODO comment.",
      );
    const exports = await loadModule(file);
    const migration = unwrapDefault(exports.default ?? exports.migration);
    if (!isDefinedMigration(migration))
      throw new Error(
        `migrations/${name}: export default m.defineMigration({...}) (from "jazz-tools": \`import { schema as s, migration as m }\`).`,
      );
    const fromFile = MIGRATION_FILE.exec(name);
    const fromHash = (migration.fromHash ?? fromFile?.[1])?.toLowerCase();
    const toHash = (migration.toHash ?? fromFile?.[2])?.toLowerCase();
    if (!fromHash || !toHash)
      throw new Error(
        `migrations/${name}: name its versions with fromHash and toHash (or end the file name with -<from>-<to>.ts).`,
      );
    out.push({
      file: name,
      fromHash: shortSchemaHash(fromHash),
      toHash: shortSchemaHash(toHash),
      migration,
    });
  }
  return out;
}

interface SnapshotEntry {
  file: string;
  timestamp?: string;
  hash: string;
  schema: WasmSchema;
}

/** `migrations/snapshots/*.json`, each with its full hash. */
export async function listSnapshots(migrationsDir: string): Promise<SnapshotEntry[]> {
  const dir = join(migrationsDir, "snapshots");
  const out: SnapshotEntry[] = [];
  for (const file of await listDir(dir)) {
    const match = SNAPSHOT_FILE.exec(file);
    if (!match) continue;
    const schema = JSON.parse(await readFile(join(dir, file), "utf8")) as WasmSchema;
    const hash = await schemaHashOf(JSON.stringify({ tables: schema }));
    if (shortSchemaHash(hash) !== match[2]!.toLowerCase())
      throw new Error(
        `migrations/snapshots/${file}: its schema hashes to ${shortSchemaHash(hash)}, not ${match[2]}. Snapshots are written by \`jazz-tools migrations create\`; don't edit them.`,
      );
    out.push({ file, ...(match[1] ? { timestamp: match[1] } : {}), hash, schema });
  }
  return out;
}

// ============================================================================
// Encryption declarations beside snapshots
// ============================================================================

/**
 * A version's encryption entries, by table: each table's `encryption` as
 * `jazz.app.json` writes it. A snapshot holds what is stored (an encrypted
 * column is `bytes`), so the entries of a version that declares encryption
 * are kept beside its snapshot, in `<snapshot>.encryption.json`.
 */
type EncryptionEntries = Record<string, ReadableJson>;

export function encryptionEntries<T>(
  tables: Record<string, { encryption?: T }>,
): Record<string, T> {
  const entries: Record<string, T> = {};
  for (const [name, table] of Object.entries(tables))
    if (table.encryption !== undefined) entries[name] = table.encryption;
  return entries;
}

/** The encrypted columns of `table` in `entries`. */
function encryptedColumns(entries: EncryptionEntries, table: string): Set<string> {
  const entry = entries[table] as { columns?: Record<string, unknown> } | undefined;
  return new Set(Object.keys(entry?.columns ?? {}));
}

function entriesFile(snapshotFile: string): string {
  return snapshotFile.replace(/\.json$/i, ".encryption.json");
}

/** A `<snapshot>.encryption.json`'s text. */
export function encryptionEntriesText(entries: Record<string, unknown>): string {
  return `${JSON.stringify({ tables: entries }, null, 2)}\n`;
}

/**
 * `migrations/system-policies.ts`: the version of the policies Jazz derives
 * for its system tables that `migrations create` moved a `schema.ts` app to
 * ({@link recordedSystemPolicies}).
 *
 * It is a `.ts` file in `migrations/` so that jazz-tools 2.0.0-beta.9 and
 * older, which load every such file as a migration and read nothing else
 * they don't know, refuse the app, naming the file, instead of writing it
 * back to the first release's version.
 */
export const SYSTEM_POLICIES_FILE = "system-policies.ts";

/**
 * The `error.code` of a refusal of system policies newer than this Jazz
 * derives, as the loaders and `generate` give it.
 */
const UNSUPPORTED_SYSTEM_POLICIES = "JAZZ_UNSUPPORTED_SYSTEM_POLICIES";

/** The newest system policies version this Jazz derives. */
export async function latestSystemPolicies(): Promise<number> {
  return (await jazzNapi()).latestSystemPolicies();
}

/** `migrations/system-policies.ts`'s text for `version`. */
export function systemPoliciesText(version: number): string {
  return [
    "// Written by `jazz-tools migrations create`; don't edit it.",
    `// This app is on Jazz's system policies version ${version}, which needs jazz-tools newer`,
    "// than 2.0.0-beta.9. Older versions refuse this file, so they can't move the app back.",
    `export default { systemPolicies: ${version} };`,
    "",
  ].join("\n");
}

/**
 * The app's `encryption.systemPolicies`: what `migrations/system-policies.ts`
 * records, 1 (the first release's) without that file. `migrations create`
 * writes the newest version Jazz has there, so the app moves only there,
 * and never back.
 */
export async function recordedSystemPolicies(
  migrationsDir: string,
  loadModule: ModuleLoader,
): Promise<number> {
  const file = join(migrationsDir, SYSTEM_POLICIES_FILE);
  if (!(await listDir(migrationsDir)).includes(SYSTEM_POLICIES_FILE)) return 1;
  const recorded = (unwrapDefault((await loadModule(file)).default) as { systemPolicies?: unknown })
    ?.systemPolicies;
  if (typeof recorded !== "number" || !Number.isInteger(recorded) || recorded < 1)
    throw new Error(
      `migrations/${SYSTEM_POLICIES_FILE}: export default { systemPolicies: <a positive integer> }. It is written by \`jazz-tools migrations create\`; don't edit it.`,
    );
  return recorded;
}

/**
 * The encryption entries of `snapshot`'s version: none for a version without
 * Jazz's system tables, else its `.encryption.json`, which must be there.
 */
async function snapshotEntries(
  migrationsDir: string,
  version: SnapshotEntry | string,
  snapshots: readonly SnapshotEntry[],
  files: readonly LoadedMigrationFile[],
  before = files.length,
): Promise<EncryptionEntries | undefined> {
  const short = typeof version === "string" ? version : shortSchemaHash(version.hash);
  const snapshot =
    typeof version === "string"
      ? snapshots.filter(({ hash }) => shortSchemaHash(hash) === short).at(-1)
      : version;
  let entries: EncryptionEntries | undefined;
  if (snapshot) {
    const file = entriesFile(snapshot.file);
    try {
      entries = parseEncryptionEntries(
        file,
        await readFile(join(migrationsDir, "snapshots", file), "utf8"),
      );
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
      if (!hasSystemTables(snapshot.schema)) return {};
      throw new Error(
        `migrations/snapshots/${snapshot.file}: version ${short} declares encryption ` +
          `(it has Jazz's system tables), but migrations/snapshots/${file}, which holds its encryption ` +
          "declarations, is missing. Restore it from version control.",
      );
    }
  } else {
    entries = await sidecarEntries(migrationsDir, short);
  }

  if (!entries || Object.keys(entries).length === 0) return entries;
  // The snapshot is written before the author chooses whether this is a rename.
  let index = before - 1;
  while (index >= 0 && files[index]!.toHash !== short) index--;
  const migration = files[index];
  const steps = migration?.migration.steps;
  if (
    migration &&
    steps &&
    (steps.renameTables ||
      Object.values(steps.migrate ?? {}).some((columns) =>
        Object.values(columns).some((step) => "renameFrom" in step),
      ))
  ) {
    const previous = await snapshotEntries(
      migrationsDir,
      migration.fromHash,
      snapshots,
      files,
      index,
    );
    if (previous) pinEncryptedEnums(entries, previous, false, steps);
  }
  return entries;
}

/**
 * Read a `<snapshot>.encryption.json`: `{ "tables": { <table>: <encryption> } }`,
 * each entry as `jazz.app.json` writes a table's `encryption`, with a widened
 * enum's `sealedType`. Pinned by `fixtures/encryption-sidecar/sealed-type.encryption.json`.
 */
export function parseEncryptionEntries(file: string, text: string): EncryptionEntries {
  const parsed = JSON.parse(text) as { tables?: EncryptionEntries };
  if (!parsed || typeof parsed.tables !== "object" || parsed.tables === null)
    throw new Error(
      `migrations/snapshots/${file}: expected { "tables": { <table>: <encryption> } }.`,
    );
  return parsed.tables;
}

/**
 * The encryption entries kept for version `short` in a `.encryption.json`
 * of its own, if there is one: what a version whose snapshot is missing
 * still records of its declarations.
 */
async function sidecarEntries(
  migrationsDir: string,
  short: string,
): Promise<EncryptionEntries | undefined> {
  const dir = join(migrationsDir, "snapshots");
  const file = (await listDir(dir))
    .filter((name) => name.toLowerCase().endsWith(`${short}.encryption.json`))
    .sort()
    .at(-1);
  if (!file) return undefined;
  return parseEncryptionEntries(file, await readFile(join(dir, file), "utf8"));
}

/** `tables` without any table's encryption entry. */
function withoutEntries(tables: Record<string, ReadableTable>): Record<string, ReadableTable> {
  return Object.fromEntries(
    Object.entries(tables).map(([name, { encryption: _entry, ...table }]) => [name, table]),
  );
}

/** `tables` with each table's encryption entry from `entries`. */
function withEntries(
  tables: Record<string, ReadableTable>,
  entries: EncryptionEntries,
  version: string,
): Record<string, ReadableTable> {
  const out = { ...tables };
  for (const [name, entry] of Object.entries(entries)) {
    if (!out[name])
      throw new Error(
        `version ${version}: its encryption declarations name table ${name}, which the version doesn't have.`,
      );
    out[name] = { ...out[name], encryption: entry };
  }
  return out;
}

/** Keep the original sealed enum type beside the declaration made by schema.ts. */
function pinEncryptedEnums(
  entries: EncryptionEntries,
  previous: EncryptionEntries,
  sameVersion: boolean,
  steps?: ReadableMigrationSteps,
): void {
  type EnumType = { enum?: string[]; optional?: boolean };
  type EncryptedColumn = EnumType & {
    type?: EnumType;
    sealedType?: EnumType;
    default?: ReadableJson;
  };
  type Entry = { columns: Record<string, EncryptedColumn | string> };
  const appends = appendsEnumVariants;

  const renames = steps?.renameTables;
  const migrate = steps?.migrate;
  for (const [table, entry] of Object.entries(entries)) {
    const oldTable = renames && Object.hasOwn(renames, table) ? renames[table]! : table;
    if (!Object.hasOwn(previous, oldTable)) continue;
    const before = (previous[oldTable] as unknown as Entry | undefined)?.columns;
    if (!before) continue;
    const current = entry as unknown as Entry;
    const columns = { ...current.columns };
    const columnSteps = migrate && Object.hasOwn(migrate, table) ? migrate[table] : undefined;
    for (const [name, column] of Object.entries(current.columns)) {
      const step = columnSteps && Object.hasOwn(columnSteps, name) ? columnSteps[name] : undefined;
      const renamedFrom = step && "renameFrom" in step ? step.renameFrom : undefined;
      if (steps && renamedFrom === undefined && (oldTable === table || step)) continue;
      const oldName = renamedFrom ?? name;
      const old = Object.hasOwn(before, oldName) ? before[oldName] : undefined;
      if (!old || typeof old !== "object" || typeof column !== "object") continue;
      const oldType = old.type ?? old;
      const { default: defaultValue, ...declared } = column;
      const currentType = declared.type ?? declared;
      if (sameVersion && appends(oldType, currentType)) {
        throw new Error(
          `${table}.${name}: adding variants to an encrypted enum leaves the schema version unchanged. ` +
            "Make a schema change that creates a new version, such as adding an index, " +
            "and run jazz-tools migrations create again.",
        );
      }
      const sealed = old.sealedType ?? oldType;
      if (column.sealedType || !appends(sealed, currentType)) continue;
      columns[name] = {
        type: currentType,
        sealedType: { enum: sealed.enum, ...(sealed.optional ? { optional: true } : {}) },
        ...(defaultValue !== undefined ? { default: defaultValue } : {}),
      };
    }
    entries[table] = { ...current, columns } as ReadableJson;
  }
}

async function checkSnapshotEncryption(
  previous: SnapshotEntry,
  previousEntries: EncryptionEntries,
  currentTables: Record<string, ReadableTable>,
  currentEntries: EncryptionEntries,
): Promise<void> {
  if (Object.keys(previousEntries).length === 0 && Object.keys(currentEntries).length === 0) return;
  const { tables } = await snapshotToVersion(previous.schema);
  const previousTables = withEntries(tables, previousEntries, shortSchemaHash(previous.hash));
  const app = (tables: Record<string, ReadableTable>) =>
    JSON.stringify({
      $schema: "https://jazz.tools/schemas/jazz.app.v1.json",
      tables: withoutTransforms(tables),
    });
  (await jazzNapi()).checkEncryptionMigration(app(previousTables), app(currentTables));
}

export interface MigrationHistory {
  /** Current readable tables with the pins kept in their snapshot. */
  tables: Record<string, ReadableTable>;
  /** Earlier versions, oldest first, by short hash: `jazz.app.json`'s `history`. */
  history: Record<string, ReadableVersion>;
  /** `jazz.app.json`'s `migrations`, in file order. */
  migrations: ReadableMigration[];
  /** The current schema's full hash. */
  current: string;
  /** `jazz.app.json`'s `encryption.systemPolicies` ({@link recordedSystemPolicies}). */
  systemPolicies: number;
  /** The current version's `systemTablesVersion`: its newest snapshot's. */
  systemTablesVersion: number;
  /** What to say when the current version is an earlier one again. */
  back?: string;
}

/**
 * The history `jazz.app.json` ships, from `migrations/*.ts` and
 * `migrations/snapshots/*.json`: every version a migration names (but the
 * current one) and the migrations. A version without a snapshot is derived
 * from its neighbour along the migration, through the migration's witness
 * tables, and must hash to the name the migration gives it.
 */
export async function loadMigrationHistory(options: {
  migrationsDir: string;
  /** The current schema's tables, readable (`jazz.app.json`'s `tables`). */
  currentTables: Record<string, ReadableTable>;
  loadModule: ModuleLoader;
}): Promise<MigrationHistory> {
  const snapshots = await listSnapshots(options.migrationsDir);
  // The current version has the system tables `migrations create` last
  // wrote a snapshot with.
  const newest =
    snapshots
      .filter((snapshot) => snapshot.timestamp)
      .sort((a, b) => (a.file < b.file ? -1 : 1))
      .at(-1) ?? snapshots.at(-1);
  const systemTablesVersion = newest ? await systemTablesVersionOf(newest.schema) : 1;
  const current = await snapshotFromVersion(options.currentTables, systemTablesVersion);
  const currentShort = shortSchemaHash(current.hash);
  const currentEntries = encryptionEntries<ReadableJson>(options.currentTables);
  let files: LoadedMigrationFile[];
  try {
    files = await loadMigrationFiles(options.migrationsDir, options.loadModule);
  } catch (error) {
    // The undone edit's migration may still have TODOs: don't ask for them.
    await earlierVersion(
      options.migrationsDir,
      current,
      await namedMigrations(options.migrationsDir),
      snapshots,
      true,
    );
    throw error;
  }
  const back = await earlierVersion(options.migrationsDir, current, files, snapshots);
  // The current version's snapshot must declare what schema.ts declares:
  // the hash doesn't cover a plaintext type.
  const currentSnapshot = snapshots.filter((snapshot) => snapshot.hash === current.hash).at(-1);
  let tables = options.currentTables;
  if (currentSnapshot) {
    const previousEntries =
      (await snapshotEntries(options.migrationsDir, currentSnapshot, snapshots, files)) ?? {};
    pinEncryptedEnums(currentEntries, previousEntries, true);
    tables = withEntries(tables, currentEntries, currentShort);
    await checkSnapshotEncryption(currentSnapshot, previousEntries, tables, currentEntries);
  }
  const systemPolicies = await recordedSystemPolicies(options.migrationsDir, options.loadModule);
  if (files.length === 0)
    return {
      tables,
      history: {},
      migrations: [],
      current: current.hash,
      systemPolicies,
      systemTablesVersion,
    };

  const latestTables = (await jazzNapi()).latestSystemTablesVersion();
  const versions = new Map<string, Record<string, ReadableTable>>();
  // Each version's system tables version, as its snapshot has them.
  const tablesVersions = new Map<string, number>([[currentShort, systemTablesVersion]]);
  versions.set(
    currentShort,
    withEntries((await snapshotToVersion(current.schema)).tables, currentEntries, currentShort),
  );
  for (const snapshot of snapshots) {
    const short = shortSchemaHash(snapshot.hash);
    tablesVersions.set(short, await systemTablesVersionOf(snapshot.schema));
    versions.set(
      short,
      withEntries(
        (await snapshotToVersion(snapshot.schema)).tables,
        (await snapshotEntries(options.migrationsDir, snapshot, snapshots, files)) ?? {},
        short,
      ),
    );
  }

  // Derive what no snapshot holds, walking migrations until nothing changes.
  // A derived version takes its encryption declarations from its own
  // `.encryption.json` when that is kept; in an app that declares
  // encryption, a version without one can't be known to declare none.
  const declaresEncryption =
    Object.keys(currentEntries).length > 0 ||
    snapshots.some((snapshot) => hasSystemTables(snapshot.schema));
  const failures = new Map<string, string>();
  for (let progress = true; progress;) {
    progress = false;
    for (const entry of files) {
      for (const [known, unknown, direction] of [
        [entry.toHash, entry.fromHash, "backward"],
        [entry.fromHash, entry.toHash, "forward"],
      ] as const) {
        if (versions.has(unknown) || !versions.has(known)) continue;
        // A witness table holds what is stored, not an encryption declaration:
        // the version's own `.encryption.json` gives its declarations.
        const kept = await snapshotEntries(options.migrationsDir, unknown, snapshots, files);
        if (!kept && declaresEncryption) {
          failures.set(
            unknown,
            `the app declares encryption, and neither the version's snapshot nor its ` +
              `.encryption.json is there to say which of its tables are encrypted; restore ` +
              `migrations/snapshots/*-${unknown}.json and its .encryption.json from version control`,
          );
          continue;
        }
        const rebuilt = deriveVersion(
          kept ? withoutEntries(versions.get(known)!) : versions.get(known)!,
          entry.migration,
          direction,
        );
        let derived: Record<string, ReadableTable>;
        try {
          derived = kept ? withEntries(rebuilt, kept, unknown) : rebuilt;
        } catch (error) {
          failures.set(unknown, `${entry.file}: ${(error as Error).message}`);
          continue;
        }
        // A version keeps its own system tables: those of the version it is
        // derived from, unless `migrations create` moved the app between
        // them, so each version this Jazz knows is tried.
        const knownVersion = tablesVersions.get(known) ?? 1;
        const candidates = [
          knownVersion,
          ...Array.from({ length: latestTables }, (_, index) => index + 1).filter(
            (version) => version !== knownVersion,
          ),
        ];
        let hash: string | undefined;
        let matched: number | undefined;
        try {
          for (const version of candidates) {
            hash = shortSchemaHash((await snapshotFromVersion(derived, version)).hash);
            if (hash === unknown) {
              matched = version;
              break;
            }
          }
        } catch (error) {
          failures.set(unknown, `${entry.file}: ${(error as Error).message}`);
          continue;
        }
        if (matched === undefined) {
          failures.set(
            unknown,
            `${entry.file}: its ${direction === "backward" ? "from" : "to"} tables give version ${hash}, not ${unknown}`,
          );
          continue;
        }
        versions.set(unknown, derived);
        tablesVersions.set(unknown, matched);
        progress = true;
      }
    }
  }

  const history: Record<string, ReadableVersion> = {};
  const migrations: ReadableMigration[] = [];
  for (const entry of files) {
    for (const hash of [entry.fromHash, entry.toHash]) {
      if (hash === currentShort || history[hash]) continue;
      const tables = versions.get(hash);
      if (!tables)
        throw new Error(
          `migrations/${entry.file}: no snapshot of version ${hash} (migrations/snapshots/*-${hash}.json), ` +
            `and it can't be derived from the migrations around it` +
            (failures.has(hash) ? ` (${failures.get(hash)})` : "") +
            ".",
        );
      const version = tablesVersions.get(hash) ?? 1;
      history[hash] = version > 1 ? { tables, systemTablesVersion: version } : { tables };
    }
    checkWitnessTextMerges(entry, versions);
    migrations.push({
      ...(entry.fromHash === currentShort ? {} : { from: entry.fromHash }),
      ...(entry.toHash === currentShort ? {} : { to: entry.toHash }),
      ...(entry.migration.steps as Omit<ReadableMigration, "from" | "to">),
    });
  }
  for (const step of await unwrittenSteps(current, files, Object.keys(history), snapshots))
    migrations.push({ ...step, migrate: {} });
  return {
    tables,
    history,
    migrations,
    current: current.hash,
    systemPolicies,
    systemTablesVersion,
    ...(back ? { back } : {}),
  };
}

/**
 * The steps between versions of the history that no migration joins, as one
 * has the other's rows: up to beta.11, `migrations create` wrote only a
 * snapshot for an added index, say. Stores hold such a step from the earlier
 * version to the later one. The loader finds them for an app that only ever
 * went forward, as it leads every version on to the current one; for an app
 * that went back it wouldn't find the same, so the file names them.
 */
async function unwrittenSteps(
  current: { hash: string; schema: WasmSchema },
  migrations: readonly MigrationEdge[],
  history: readonly string[],
  snapshots: readonly SnapshotEntry[],
): Promise<{ from?: string; to: string }[]> {
  const now = shortSchemaHash(current.hash);
  const schemas = new Map([[now, current.schema]]);
  // In the order they were made; a current one without a snapshot is new.
  const made: string[] = [];
  for (const { hash, timestamp, schema } of [...snapshots].sort((a, b) =>
    a.file < b.file ? -1 : 1,
  )) {
    const version = shortSchemaHash(hash);
    if (!timestamp || made.includes(version)) continue;
    if (version !== now && !history.includes(version)) continue;
    schemas.set(version, schema);
    made.push(version);
  }
  if (!made.includes(now)) made.push(now);

  type Step = { fromHash: string; toHash: string };
  /** The versions `steps` join to `version`, in either direction, with it. */
  const joinedTo = (version: string, steps: readonly Step[]) => {
    const joined = new Set([version]);
    for (const hash of joined)
      for (const { fromHash, toHash } of steps)
        if (fromHash === hash) joined.add(toHash);
        else if (toHash === hash) joined.add(fromHash);
    return joined;
  };
  const keepsRows = (from: string, to: string) =>
    rowsPassUnchanged(schemas.get(from)!, schemas.get(to)!);

  const stored: Step[] = [];
  for (const [index, toHash] of made.entries())
    for (const fromHash of made.slice(0, index))
      if (
        !joinedTo(toHash, [...migrations, ...stored]).has(fromHash) &&
        (await keepsRows(fromHash, toHash))
      )
        stored.push({ fromHash, toHash });

  // What the loader finds: it leads each version the current one isn't joined
  // to on to the next in the file that is (`check_history` in Rust).
  const found: Step[] = [];
  const file = [...history.filter((version) => schemas.has(version)), now];
  const passed = new Set<string>();
  for (;;) {
    const reached = joinedTo(now, [...migrations, ...found]);
    const fromHash = file.find((version) => !reached.has(version) && !passed.has(version));
    if (!fromHash) break;
    passed.add(fromHash);
    for (const toHash of file.slice(file.indexOf(fromHash) + 1))
      if (reached.has(toHash) && (await keepsRows(fromHash, toHash))) {
        found.push({ fromHash, toHash });
        break;
      }
  }
  const finds = ({ fromHash, toHash }: Step) =>
    found.some((step) => step.fromHash === fromHash && step.toHash === toHash);
  if (found.length === stored.length && stored.every(finds)) return [];
  // It finds those to the current version by itself.
  return stored
    .filter(({ toHash }) => toHash !== now)
    .map(({ fromHash, toHash }) => ({
      ...(fromHash === now ? {} : { from: fromHash }),
      to: toHash,
    }));
}

type MigrationEdge = Pick<LoadedMigrationFile, "file" | "fromHash" | "toHash">;

/** The migrations `migrations create` named, by the versions in their file names, without loading them. */
async function namedMigrations(migrationsDir: string): Promise<MigrationEdge[]> {
  return (await listDir(migrationsDir)).flatMap((file) => {
    const match = MIGRATION_FILE.exec(file);
    return match
      ? [{ file, fromHash: match[1]!.toLowerCase(), toHash: match[2]!.toLowerCase() }]
      : [];
  });
}

/** What to do about an undone edit that was deployed. */
const DEPLOYED = {
  kept:
    "keep its migration. `generate` ships it, so clients on the later versions keep working, and what " +
    "they wrote is kept: it shows again when schema.ts is at that version again.",
  encryption:
    "keep its migration, and put the edit back in schema.ts. An app can't go back to a version from before " +
    "it had encryption: the server refuses it, as that version can't serve encrypted data.",
  unfinished:
    "keep its migration, and resolve its TODOs: `generate` ships it, so that clients on the later " +
    "versions keep working.",
};

/**
 * What to say when the schema is an earlier version again: one a migration
 * leads away from, as a version is named by its content (#6776). Refuses it
 * where that can't work: before the version that added encryption, or while
 * the undone edit's migration is `unfinished`. Says how to undo an edit that
 * was never deployed; nothing here can tell whether it was, so the condition
 * comes first.
 */
async function earlierVersion(
  migrationsDir: string,
  { hash, schema }: { hash: string; schema: WasmSchema },
  migrations: readonly MigrationEdge[],
  snapshots: readonly SnapshotEntry[],
  unfinished = false,
): Promise<string | undefined> {
  const current = shortSchemaHash(hash);
  if (!migrations.some((migration) => migration.fromHash === current)) return undefined;
  // A version `migrations create` wrote only a snapshot for follows the one
  // before it whose rows it keeps.
  const steps = migrations.map(({ fromHash, toHash }) => ({ fromHash, toHash }));
  const reached = new Set(migrations.map(({ toHash }) => toHash));
  const timestamped = snapshots
    .filter((snapshot) => snapshot.timestamp)
    .sort((a, b) => (a.file < b.file ? -1 : 1));
  const last = timestamped.map((entry) => shortSchemaHash(entry.hash)).lastIndexOf(current);
  for (const [index, snapshot] of timestamped.entries()) {
    const hash = shortSchemaHash(snapshot.hash);
    if (hash === current || reached.has(hash)) continue;
    for (const before of timestamped.slice(0, index).reverse()) {
      if (!(await rowsPassUnchanged(before.schema, snapshot.schema))) continue;
      const fromHash = shortSchemaHash(before.hash);
      // One older than the current version's last snapshot came before the
      // undone edit, and may have been deployed.
      if (fromHash !== current || index > last) steps.push({ fromHash, toHash: hash });
      break;
    }
  }
  // The versions made from the current one.
  const later = new Set<string>();
  for (let size = -1; size !== later.size;) {
    size = later.size;
    for (const { fromHash, toHash } of steps)
      if (toHash !== current && (fromHash === current || later.has(fromHash))) later.add(toHash);
  }
  const encrypts =
    !hasSystemTables(schema) &&
    snapshots.some(
      (entry) => later.has(shortSchemaHash(entry.hash)) && hasSystemTables(entry.schema),
    );
  const deployed = DEPLOYED[encrypts ? "encryption" : unfinished ? "unfinished" : "kept"];
  const said = (text: string) => {
    if (encrypts || unfinished) throw new Error(text);
    return text;
  };
  // The app may have gone back from other edits before, which were deployed
  // more likely than not: only the newest one's files are ever offered for
  // deletion. For a refusal over encryption, the newest that has it.
  const newest = timestamped
    .filter(
      (entry) =>
        later.has(shortSchemaHash(entry.hash)) && (!encrypts || hasSystemTables(entry.schema)),
    )
    .at(-1);
  const edit = new Set(newest ? [shortSchemaHash(newest.hash)] : later);
  for (const hash of edit)
    for (const { fromHash, toHash } of steps)
      if (fromHash === hash && later.has(toHash)) edit.add(toHash);
      else if (toHash === hash && later.has(fromHash)) edit.add(fromHash);
  const led = migrations.filter(({ fromHash, toHash }) => later.has(fromHash) || later.has(toHash));
  const removed = led.filter(({ fromHash, toHash }) => edit.has(fromHash) || edit.has(toHash));
  const others = led.filter((migration) => !removed.includes(migration));
  const undone = `schema.ts is back at an earlier version of the schema (${current}), which these migrations lead away from:`;
  const list = (files: readonly string[]) => files.map((file) => `  migrations/${file}`).join("\n");
  // Another branch's versions lead into them too: deleting would strand those.
  const merged = removed.some(({ fromHash }) => fromHash !== current && !later.has(fromHash));
  if (merged)
    return said(
      `${undone}\n${list(led.map(({ file }) => file))}\n` +
        `Other versions lead to the same ones, so they can't simply be deleted. If the edit was deployed: ${deployed}`,
    );
  const kept = new Set(await listDir(join(migrationsDir, "snapshots")));
  const files = [
    ...removed.map(({ file }) => file),
    ...snapshots
      .filter((snapshot) => edit.has(shortSchemaHash(snapshot.hash)))
      .flatMap(({ file }) => [file, entriesFile(file)].filter((name) => kept.has(name)))
      .map((file) => `snapshots/${file}`),
    // A plain app has none: an undone edit that added encryption wrote it.
    ...(hasSystemTables(schema)
      ? []
      : (await listDir(migrationsDir)).filter((file) => file === SYSTEM_POLICIES_FILE)),
  ];
  return said(
    `${undone}\n${list(led.map(({ file }) => file))}\n\n` +
      (others.length > 0
        ? "The app went back from more than one edit. The steps below are for the newest one alone. " +
          `Keep the files of the others:\n${list(others.map(({ file }) => file))}\n\n`
        : "") +
      "Only if this edit was never deployed, " +
      (edit.size > 1 ? `nor any of its versions (${[...edit].join(", ")}), ` : "") +
      (encrypts || unfinished ? "undo it by hand" : "you can remove it by hand") +
      " (after a deploy, deleting these files breaks the history the server and clients rely on):\n" +
      "1. Delete these files:\n" +
      `${list(files)}\n` +
      "2. Restore the generated files (jazz.app.json, jazz.permissions.json, jazz.generated.ts) as they were " +
      "before the edit, from version control.\n" +
      "3. Run `npx jazz-tools generate`.\n\n" +
      `If it was deployed: ${deployed}`,
  );
}

/**
 * A witness may give a `bytes` column a text strategy only where that column
 * is an encrypted text column as stored: a column the version it describes
 * declares encrypted. On a plain `bytes` column it is refused, as Rust
 * refuses it in a version's tables.
 */
function checkWitnessTextMerges(
  entry: LoadedMigrationFile,
  versions: ReadonlyMap<string, Record<string, ReadableTable>>,
): void {
  for (const [side, hash] of [
    ["from", entry.fromHash],
    ["to", entry.toHash],
  ] as const) {
    const witness = entry.migration[side] as Record<string, unknown>;
    const version = versions.get(hash);
    for (const [table, source] of Object.entries(witness ?? {})) {
      const declared = (version?.[table] as { encryption?: { columns?: object } } | undefined)
        ?.encryption?.columns;
      for (const [name, column] of Object.entries(witnessColumns(source as never))) {
        if (
          column.sqlType !== "BYTEA" ||
          (column.mergeStrategy !== "text" &&
            column.mergeStrategy !== "markdown" &&
            column.mergeStrategy !== "html")
        )
          continue;
        if (declared && Object.hasOwn(declared, name)) continue;
        throw new Error(
          `migrations/${entry.file}: ${side}.${table}.${name}: a text merge strategy on a ` +
            "`bytes` column is only for an encrypted text column; declare the column " +
            "encrypted as a string",
        );
      }
    }
  }
}

// ============================================================================
// migrations create
// ============================================================================

function createTimestamp(now: Date = new Date()): string {
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${now.getUTCFullYear()}${pad(now.getUTCMonth() + 1)}${pad(now.getUTCDate())}T${pad(now.getUTCHours())}${pad(now.getUTCMinutes())}${pad(now.getUTCSeconds())}`;
}

function timestampDate(timestamp: string): Date {
  const m = /^(\d{4})(\d{2})(\d{2})T(\d{2})(\d{2})(\d{2})$/.exec(timestamp);
  if (!m) return new Date(0);
  return new Date(Date.UTC(+m[1]!, +m[2]! - 1, +m[3]!, +m[4]!, +m[5]!, +m[6]!));
}

function normalizeMigrationName(name: string): string {
  const normalized = name
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "");
  if (normalized.length === 0)
    throw new Error("Migration name must contain at least one ASCII letter or digit.");
  return normalized;
}

/** The versions `migrations/*.ts` name, by short hash: with the current one, those `generate` knows. */
async function versionsWithMigrations(
  migrationsDir: string,
  loadModule: ModuleLoader,
): Promise<ReadonlySet<string>> {
  const versions = new Set<string>();
  // A file with unresolved TODOs isn't loaded, but its name gives its versions.
  for (const name of await listDir(migrationsDir))
    for (const hash of MIGRATION_FILE.exec(name)?.slice(1) ?? []) versions.add(hash.toLowerCase());
  for (const file of await loadMigrationFiles(migrationsDir, loadModule, true))
    versions.add(file.fromHash).add(file.toHash);
  return versions;
}

/**
 * Whether `to` needs a migration from the version `from`, as `generate`
 * decides it. Rust's `schemaNeedsNewVersion` is the rule both follow. A
 * version whose rows pass unchanged needs no file when `generate` finds
 * `from` in the app's history already: its loader connects the two.
 */
async function requiresMigration(
  from: SnapshotEntry,
  to: { schema: WasmSchema },
  known: () => Promise<ReadonlySet<string>>,
): Promise<boolean> {
  if (await sameVersion(from.schema, to.schema)) return false;
  return (
    !(await rowsPassUnchanged(from.schema, to.schema)) ||
    !(await known()).has(shortSchemaHash(from.hash))
  );
}

/** Whether two schemas are one version: Rust's `schemaNeedsNewVersion` says no. */
async function sameVersion(from: WasmSchema, to: WasmSchema): Promise<boolean> {
  return !(await jazzNapi()).schemaNeedsNewVersion(
    JSON.stringify({ tables: from }),
    JSON.stringify({ tables: to }),
  );
}

/** Whether two versions declare the same encryption: an enum's variants, say, aren't in the schema. */
function sameEntries(left: EncryptionEntries = {}, right: EncryptionEntries = {}): boolean {
  return encryptionEntriesText(left) === encryptionEntriesText(right);
}

async function keepsRowsOfMigrated(
  schema: WasmSchema,
  snapshots: readonly SnapshotEntry[],
  migrated: ReadonlySet<string>,
): Promise<boolean> {
  for (const snapshot of snapshots)
    if (
      migrated.has(shortSchemaHash(snapshot.hash)) &&
      (await rowsPassUnchanged(snapshot.schema, schema))
    )
      return true;
  return false;
}

/** The oldest version the migrations name whose rows `schema` keeps: the one `generate` joins it to. */
async function migratedWithRowsOf(
  schema: WasmSchema,
  snapshots: readonly SnapshotEntry[],
  known: () => Promise<ReadonlySet<string>>,
): Promise<SnapshotEntry | undefined> {
  for (const name of await known()) {
    const snapshot = snapshots.find(({ hash }) => shortSchemaHash(hash) === name);
    if (snapshot && (await rowsPassUnchanged(snapshot.schema, schema))) return snapshot;
  }
  return undefined;
}

/**
 * The version of the migrations that the version `generate` last took went
 * back to, if it did: migrations lead away from it, and `generate` knew the
 * latest one. (A file kept from before a merge doesn't know what the other
 * branch added, and the next edit must follow that.)
 */
async function wentBackTo(
  version: { hash: string; schema: WasmSchema },
  generated: GeneratedVersion,
  latest: SnapshotEntry,
  snapshots: readonly SnapshotEntry[],
  known: () => Promise<ReadonlySet<string>>,
): Promise<SnapshotEntry | undefined> {
  if (
    !generated.history.includes(shortSchemaHash(latest.hash)) ||
    (await rowsPassUnchanged(version.schema, latest.schema))
  )
    return undefined;
  return migratedWithRowsOf(version.schema, snapshots, known);
}

/** Rust's `schemasAreCompatible`: the rule a deployment connects versions without a migration by. */
async function rowsPassUnchanged(from: WasmSchema, to: WasmSchema): Promise<boolean> {
  return (await jazzNapi()).schemasAreCompatible(
    JSON.stringify({ tables: from }),
    JSON.stringify({ tables: to }),
  );
}

function snapshotText(schema: WasmSchema): string {
  return `${JSON.stringify(schema, null, 2)}\n`;
}

export interface CreateMigrationResult {
  /** Whether anything was written. */
  changed: boolean;
  /** The first snapshot of a project without one: nothing to diff against yet. */
  initial?: boolean;
  /** False when `generate` takes the new schema without a migration: only a snapshot was written. */
  migrationRequired?: boolean;
  fromHash?: string;
  toHash?: string;
  /** The migration stub written, relative to `migrationsDir`. */
  file?: string;
  /** The snapshot written, relative to `migrationsDir`. */
  snapshot?: string;
  /** The stub's TODO lines, left for the author. */
  todos?: string[];
  /** That the app moved to newer system tables or system policies. */
  note?: string;
  /** What to say when the schema is an earlier version again. */
  back?: string;
}

/** The timestamp for a snapshot written now: after every one there is. */
function nextTimestamp(snapshots: readonly SnapshotEntry[], now?: Date): string {
  const latest = snapshots
    .flatMap(({ timestamp }) => timestamp ?? [])
    .sort()
    .at(-1);
  const timestamp = createTimestamp(now);
  return latest && timestamp <= latest
    ? createTimestamp(new Date(timestampDate(latest).getTime() + 1000))
    : timestamp;
}

/** The version `generate` last took, from `jazz.app.json`. */
export interface GeneratedVersion {
  tables: Record<string, ReadableTable>;
  systemTablesVersion: number;
  /** The short hashes of the versions before it. */
  history: readonly string[];
  /** The version whose rows it keeps, if `generate` joined it to one. */
  follows?: string;
}

/** Files that record a version beside the history, for `publishMigrationFiles`. */
interface RecordedVersion {
  migration: string;
  snapshot: string;
  files: { path: string; text: string }[];
}

/**
 * The versions beside the app's history, which `generate` takes without a
 * migration: an index, say, keeps every row of a version the migrations have.
 * No migration leads from one, or it would bypass those another branch adds,
 * so the next one leads from the latest snapshot that isn't `aside`.
 *
 * Stores may hold such a version, so the history must too: `record` writes an
 * empty migration to it, and its snapshot unless it has one. One that differs
 * only in single-column indexes is the version it follows, and needs neither.
 */
async function versionsBeside(
  migrationsDir: string,
  snapshots: readonly SnapshotEntry[],
  generated:
    | { hash: string; schema: WasmSchema; entries: EncryptionEntries; follows?: string }
    | undefined,
  current: string,
  known: () => Promise<ReadonlySet<string>>,
  migrations: () => Promise<readonly LoadedMigrationFile[]>,
  name: string,
): Promise<{ aside: ReadonlySet<string>; record: RecordedVersion[]; unrelated: boolean }> {
  const sorted = [...snapshots].sort((a, b) => (a.file < b.file ? -1 : 1));
  const migrated = await known();
  const isMigrated = ({ hash }: { hash: string }) => migrated.has(shortSchemaHash(hash));
  // In the history's order: `generate` joins a version it takes to the oldest
  // one whose rows it keeps, and stores remember which.
  const order = [...migrated];
  const position = ({ hash }: SnapshotEntry) => order.indexOf(shortSchemaHash(hash));
  const anchors = sorted.filter(isMigrated).sort((a, b) => position(a) - position(b));
  const declared = async (snapshot: SnapshotEntry) =>
    snapshotEntries(migrationsDir, snapshot, snapshots, await migrations());
  const aside = new Set<string>();
  const record: RecordedVersion[] = [];
  const place = async (
    version: { hash: string; schema: WasmSchema },
    snapshot?: SnapshotEntry,
    entries?: EncryptionEntries,
    follows?: string,
  ): Promise<boolean> => {
    // One that declares its encryption differently, a widened enum, is a step
    // of its own, but only onwards: `generate` leads an older one on itself.
    for (const anchor of anchors)
      if (
        (await sameVersion(anchor.schema, version.schema)) &&
        ((snapshot && snapshot.file < anchor.file) || sameEntries(await declared(anchor), entries))
      )
        return true;
    const kept: SnapshotEntry[] = [];
    for (const anchor of anchors)
      if (await rowsPassUnchanged(anchor.schema, version.schema)) kept.push(anchor);
    const from = kept.find(({ hash }) => shortSchemaHash(hash) === follows) ?? kept[0];
    if (!from) return false;
    const short = shortSchemaHash(version.hash);
    // Dated as the version it follows, so that it never becomes the latest.
    const timestamp = from.timestamp ?? createTimestamp(new Date(0));
    const migration = `${timestamp}-${name}-${shortSchemaHash(from.hash)}-${short}.ts`;
    const file = snapshot?.file ?? `${timestamp}-${short}.json`;
    const dir = join(migrationsDir, "snapshots");
    const stub = renderMigrationStub(
      {
        fromHash: from.hash,
        toHash: version.hash,
        fromSchema: from.schema,
        toSchema: version.schema,
        toEncryption: entries,
      },
      await migrationDiff(authoredTables(from.schema), authoredTables(version.schema)),
    );
    record.push({
      migration,
      snapshot: `snapshots/${file}`,
      files: [
        { path: join(migrationsDir, migration), text: stub },
        ...(!snapshot && entries && Object.keys(entries).length > 0
          ? [{ path: join(dir, entriesFile(file)), text: encryptionEntriesText(entries) }]
          : []),
        ...(snapshot ? [] : [{ path: join(dir, file), text: snapshotText(version.schema) }]),
      ],
    });
    return true;
  };
  for (const snapshot of sorted) {
    if (isMigrated(snapshot) || snapshot.hash === current) continue;
    if (await place(snapshot, snapshot, await declared(snapshot))) aside.add(snapshot.hash);
  }
  // One recorded already is beside the history too when migrations lead on
  // from another version with its rows, and none from it.
  const edges = await namedMigrations(migrationsDir);
  for (const snapshot of anchors) {
    const group = new Set<string>();
    for (const anchor of anchors)
      if (await rowsPassUnchanged(anchor.schema, snapshot.schema))
        group.add(shortSchemaHash(anchor.hash));
    const leadOn = edges.filter(
      ({ fromHash, toHash }) => group.has(fromHash) && !group.has(toHash),
    );
    if (
      leadOn.length > 0 &&
      !leadOn.some(({ fromHash }) => fromHash === shortSchemaHash(snapshot.hash))
    )
      aside.add(snapshot.hash);
  }
  let unrelated = false;
  if (
    generated &&
    generated.hash !== current &&
    !isMigrated(generated) &&
    !sorted.some(({ hash }) => hash === generated.hash)
  ) {
    unrelated = !(await place(generated, undefined, generated.entries, generated.follows));
    // An app without migrations has one version, whatever its indexes.
    for (const snapshot of sorted)
      if (unrelated && (await sameVersion(snapshot.schema, generated.schema))) unrelated = false;
  }
  return { aside, record, unrelated };
}

/**
 * `jazz-tools migrations create`: diff the current schema against the
 * latest snapshot and, when `generate` needs a migration, write the snapshot
 * of the current schema and a migration stub (.64's shape) to fill in.
 */
export async function createMigration(options: {
  migrationsDir: string;
  currentTables: Record<string, ReadableTable>;
  name?: string;
  loadModule: ModuleLoader;
  now?: Date;
  /**
   * `generate`'s baseline for a project without snapshots: record no system
   * policies version, so the app stays on the one it has. Only `migrations
   * create` moves an app to the newest.
   */
  baselineOnly?: boolean;
  /** The version `generate` last took: see {@link placeGenerated}. */
  generated?: GeneratedVersion;
}): Promise<CreateMigrationResult> {
  const { migrationsDir } = options;
  // A recorded system policies version newer than this Jazz derives is
  // refused before anything else is read or written: the app was moved by a
  // newer jazz-tools, and a snapshot written here would carry it on.
  const napi = await jazzNapi();
  const policiesBefore = await recordedSystemPolicies(migrationsDir, options.loadModule);
  if (policiesBefore > napi.latestSystemPolicies())
    throw Object.assign(
      new Error(
        `migrations/${SYSTEM_POLICIES_FILE}: system policies version ${policiesBefore} is newer than this jazz-tools supports (up to ${napi.latestSystemPolicies()}): upgrade jazz-tools`,
      ),
      { code: UNSUPPORTED_SYSTEM_POLICIES },
    );
  const currentEntries = encryptionEntries<ReadableJson>(options.currentTables);
  const snapshots = await listSnapshots(migrationsDir);
  const timestamped = snapshots
    .filter((entry) => entry.timestamp)
    .sort((a, b) => (a.file < b.file ? -1 : 1));
  let baseline: SnapshotEntry | undefined = timestamped.at(-1);
  let files: LoadedMigrationFile[] | undefined;
  if (!baseline) {
    // Snapshots .64 named by hash alone: the version the last migration leads to.
    files = await loadMigrationFiles(migrationsDir, options.loadModule);
    const last = files.at(-1)?.toHash;
    baseline =
      (last && snapshots.find((entry) => shortSchemaHash(entry.hash) === last)) ||
      (snapshots.length === 1 ? snapshots[0] : undefined);
  }
  // The edited tables, at the system tables the latest snapshot has: the
  // first release's without one, as the loader reads a migrations directory
  // without snapshots. The app moves only with a migration, below.
  const latestTables = napi.latestSystemTablesVersion();
  let current = await snapshotFromVersion(
    options.currentTables,
    baseline ? await systemTablesVersionOf(baseline.schema) : 1,
  );
  const earlier = await earlierVersion(
    migrationsDir,
    current,
    await namedMigrations(migrationsDir),
    snapshots,
  );
  let knownVersions: Promise<ReadonlySet<string>> | undefined;
  const known = () => (knownVersions ??= versionsWithMigrations(migrationsDir, options.loadModule));
  let loadedMigrations: Promise<LoadedMigrationFile[]> | undefined;
  const migrations = () =>
    (loadedMigrations ??= loadMigrationFiles(migrationsDir, options.loadModule, true));
  const name = options.name ? normalizeMigrationName(options.name) : "unnamed";
  const version =
    options.generated &&
    (await snapshotFromVersion(options.generated.tables, options.generated.systemTablesVersion));
  const { aside, record, unrelated } = await versionsBeside(
    migrationsDir,
    snapshots,
    version && {
      ...version,
      entries: encryptionEntries<ReadableJson>(options.generated!.tables),
      follows: options.generated!.follows,
    },
    current.hash,
    known,
    migrations,
    name,
  );
  if (unrelated && baseline?.hash === current.hash)
    throw new Error(
      `jazz.app.json is at a version (${shortSchemaHash(version!.hash)}) that migrations/ doesn't have, and schema.ts is at the latest one it has. ` +
        "Restore the generated files (jazz.app.json, jazz.permissions.json, jazz.generated.ts) that belong to migrations/ " +
        "from version control, then run `npx jazz-tools generate`.",
    );
  if (baseline && aside.has(baseline.hash))
    baseline = timestamped.filter(({ hash }) => !aside.has(hash)).at(-1) ?? baseline;
  // Every branch must lead on from the same version, so of the snapshots of
  // one version no migration names yet, the first counts.
  if (
    baseline &&
    !(await known()).has(shortSchemaHash(baseline.hash)) &&
    !(await sameVersion(baseline.schema, current.schema))
  ) {
    const latest = baseline;
    const entries = await snapshotEntries(migrationsDir, latest, snapshots, await migrations());
    for (const snapshot of [...timestamped].reverse())
      if (
        (await sameVersion(snapshot.schema, latest.schema)) &&
        sameEntries(
          await snapshotEntries(migrationsDir, snapshot, snapshots, await migrations()),
          entries,
        )
      )
        baseline = snapshot;
  }
  // Back at a version the migrations have: `generate` names it as the current
  // one, and a migration to it would close a loop (#6776).
  let back: SnapshotEntry | string | undefined;
  if (baseline && baseline.hash !== current.hash) {
    const short = shortSchemaHash(current.hash);
    if ((await known()).has(short))
      back = timestamped.filter(({ hash }) => hash === current.hash).at(-1) ?? short;
    else if (!(await rowsPassUnchanged(baseline.schema, current.schema)))
      for (const snapshot of snapshots)
        if (
          (await known()).has(shortSchemaHash(snapshot.hash)) &&
          (await sameVersion(snapshot.schema, current.schema))
        )
          back = snapshot;
  }
  // The app went back before: the next edit leads on from the version it is
  // at, beside the one it went back from.
  if (baseline && version && !back)
    baseline =
      (await wentBackTo(version, options.generated!, baseline, snapshots, known)) ?? baseline;
  // An edit undone together with one that keeps every row, reordered columns,
  // say: it leads on from the version it goes back to (#6777).
  if (baseline && !back && !(await rowsPassUnchanged(baseline.schema, current.schema)))
    baseline = (await migratedWithRowsOf(current.schema, snapshots, known)) ?? baseline;
  // Up to beta.11, `migrations create` left only a snapshot for a change
  // `generate` then refused (#6773). Migrate from the version before it.
  const previous = timestamped.at(-2);
  if (
    previous &&
    baseline?.hash === current.hash &&
    !timestamped.slice(0, -1).some((entry) => entry.hash === current.hash) &&
    !(await known()).has(shortSchemaHash(current.hash)) &&
    (await rowsPassUnchanged(previous.schema, current.schema)) &&
    (await requiresMigration(previous, current, known)) &&
    // `generate` joins it to any version of the migrations with its rows.
    !(await keepsRowsOfMigrated(current.schema, snapshots, await known()))
  )
    baseline = previous;
  const timestamp = nextTimestamp(snapshots, options.now);
  const writeSnapshot = async (migration?: { file: string; stub: string }) => {
    const snapshotFile = `${timestamp}-${shortSchemaHash(current.hash)}.json`;
    const snapshotsDir = join(migrationsDir, "snapshots");
    const companions = record.flatMap(({ files }) => files);
    if (Object.keys(currentEntries).length > 0)
      companions.push({
        path: join(snapshotsDir, entriesFile(snapshotFile)),
        text: encryptionEntriesText(currentEntries),
      });
    if (migration)
      companions.push({ path: join(migrationsDir, migration.file), text: migration.stub });
    await publishMigrationFiles(companions, {
      path: join(snapshotsDir, snapshotFile),
      text: snapshotText(current.schema),
    });
    return `snapshots/${snapshotFile}`;
  };

  const [recorded] = record;
  /** The result of a run that writes no snapshot: at most the recorded versions. */
  const withoutSnapshot = async (note?: string): Promise<CreateMigrationResult> => {
    const files = record.flatMap((version) => version.files);
    if (files.length > 0) await publishMigrationFiles(files.slice(0, -1), files.at(-1)!);
    return {
      changed: Boolean(recorded || note),
      ...(recorded ? { file: recorded.migration, snapshot: recorded.snapshot } : {}),
      ...(note ? { note } : {}),
    };
  };

  // Every `migrations create` moves an encrypted app to the newest system
  // policies (generate's baseline moves nothing), writing
  // `migrations/system-policies.ts`, and says so.
  const movesPolicies =
    !options.baselineOnly &&
    Object.keys(currentEntries).length > 0 &&
    napi.latestSystemPolicies() > policiesBefore;
  const movePolicies = async () => {
    if (!movesPolicies) return;
    await mkdir(migrationsDir, { recursive: true });
    await writeFile(
      join(migrationsDir, SYSTEM_POLICIES_FILE),
      systemPoliciesText(napi.latestSystemPolicies()),
    );
  };
  const policiesNote = async (tablesVersion: number) => {
    if (!movesPolicies) return undefined;
    await movePolicies();
    return `moved the app to Jazz's system tables version ${tablesVersion} and system policies version ${napi.latestSystemPolicies()}`;
  };
  if (!baseline) {
    const note = await policiesNote(await systemTablesVersionOf(current.schema));
    return {
      changed: true,
      initial: true,
      toHash: current.hash,
      snapshot: await writeSnapshot(),
      ...(note ? { note } : {}),
    };
  }
  if (back) {
    // Its encryption must be that version's: nothing leads from the latest.
    const entries = await snapshotEntries(migrationsDir, back, snapshots, await migrations());
    if (entries && typeof back !== "string") {
      pinEncryptedEnums(currentEntries, entries, back.hash === current.hash);
      await checkSnapshotEncryption(
        back,
        entries,
        withEntries(options.currentTables, currentEntries, shortSchemaHash(current.hash)),
        currentEntries,
      );
    }
    return { ...(await withoutSnapshot()), ...(earlier ? { back: earlier } : {}) };
  }
  // Renames are suggested for tables that match exactly, indexes included, so
  // compare with the last version that has the baseline's rows.
  let compared = baseline.schema;
  for (const { schema } of [...timestamped, ...(version ? [version] : [])])
    if (await rowsPassUnchanged(baseline.schema, schema)) compared = schema;
  if (!files && hasSystemTables(baseline.schema))
    files = await loadMigrationFiles(migrationsDir, options.loadModule, true);
  const previousEntries =
    (await snapshotEntries(migrationsDir, baseline, snapshots, files ?? [])) ?? {};
  pinEncryptedEnums(currentEntries, previousEntries, baseline.hash === current.hash);
  let diff: MigrationDiff | undefined;
  let checkedEntries = currentEntries;
  if (
    Object.keys(previousEntries).length > 0 &&
    Object.keys(currentEntries).some((table) => !Object.hasOwn(baseline.schema, table))
  ) {
    diff = await migrationDiff(authoredTables(compared), authoredTables(current.schema));
    // Preflight checks the stub's suggested renames. The snapshot keeps the
    // declarations until the author chooses which renames to keep.
    checkedEntries = { ...currentEntries };
    pinEncryptedEnums(checkedEntries, previousEntries, false, {
      renameTables: Object.fromEntries(diff.renameTables.map(({ from, to }) => [to, from])),
    });
  }
  await checkSnapshotEncryption(
    baseline,
    previousEntries,
    withEntries(options.currentTables, checkedEntries, shortSchemaHash(current.hash)),
    checkedEntries,
  );
  // An unchanged encrypted app still moves to the newest system tables and
  // system policies: newer tables need a migration with no steps of the
  // app's own (below), newer policies only the baseline's recorded version.
  let movingTables = false;
  if (baseline.hash === current.hash) {
    if (!hasSystemTables(current.schema)) return withoutSnapshot();
    movingTables = latestTables > (await systemTablesVersionOf(current.schema));
    if (!movingTables) {
      return withoutSnapshot(await policiesNote(latestTables));
    }
  }
  if (!movingTables && !(await requiresMigration(baseline, current, known))) {
    const note = await policiesNote(await systemTablesVersionOf(current.schema));
    return {
      changed: true,
      migrationRequired: false,
      fromHash: baseline.hash,
      toHash: current.hash,
      snapshot: await writeSnapshot(),
      ...(recorded ? { file: recorded.migration } : {}),
      ...(note ? { note } : {}),
    };
  }
  // An encrypted app moves to the newest system tables and system policies
  // here, and only here: Jazz's loader adds the system tables' steps, so the
  // author's migration covers the app's own tables alone.
  let note: string | undefined;
  if (hasSystemTables(current.schema)) {
    const policies = napi.latestSystemPolicies();
    const moved = latestTables > (await systemTablesVersionOf(current.schema));
    if (moved) current = await snapshotFromVersion(options.currentTables, latestTables);
    if (moved || movesPolicies)
      note = `moved the app to Jazz's system tables version ${latestTables} and system policies version ${policies}`;
  }
  const toShort = shortSchemaHash(current.hash);
  const file = `${timestamp}-${name}-${shortSchemaHash(baseline.hash)}-${toShort}.ts`;
  const stub = renderMigrationStub(
    {
      fromHash: baseline.hash,
      toHash: current.hash,
      fromSchema: baseline.schema,
      toSchema: current.schema,
      toEncryption: currentEntries,
    },
    diff ?? (await migrationDiff(authoredTables(compared), authoredTables(current.schema))),
  );
  const snapshot = await writeSnapshot({ file, stub });
  await movePolicies();
  return {
    changed: true,
    migrationRequired: true,
    fromHash: baseline.hash,
    toHash: current.hash,
    file,
    snapshot,
    todos: stub.split("\n").filter((line) => UNFILLED_STUB_TODO.test(line)),
    ...(note ? { note } : {}),
  };
}
