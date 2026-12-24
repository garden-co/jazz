/** `jazz.app.json` tables → `.64` builders (`s.table(…)`) for `s.defineSchema({…})`. */
import { appendsEnumVariants } from "../encryption/sealed-enum.js";
import { EQUALITY_PREFIX } from "../encryption/table-names.js";
import type { AppJson, ColumnJson, ColumnObject, IndexJson, TableJson } from "./app-json.js";
import { jsLiteral, propKey } from "./names.js";
import type { Unsupported } from "./permissions.js";

export interface TablesPrintOptions {
  /** Print relations (current tables) or `references` (history versions, which have none). */
  relations?: boolean;
  /** The app's `transforms`, for columns naming one. */
  transforms?: AppJson["transforms"];
  path: string;
  unsupported: Unsupported[];
}

/** The object literal of tables: `{ todos: s.table(…), … }`. */
export function printTables(
  tables: Record<string, TableJson>,
  options: TablesPrintOptions,
): string {
  const entries = Object.entries(tables).map(([name, table]) => {
    const comment = table.$comment ? lineComment(table.$comment) : "";
    return `${comment}${propKey(name)}: ${printTable(table, { ...options, path: `${options.path}.${name}` })},`;
  });
  return `{\n${entries.join("\n")}\n}`;
}

export function printTable(table: TableJson, options: TablesPrintOptions): string {
  const encryption = options.relations === false ? undefined : table.encryption;
  const encryptedColumns = encryption?.columns ?? {};
  const equality = new Set(encryption?.equality);
  const tokenColumns = new Set([...equality].map((name) => `${EQUALITY_PREFIX}${name}`));
  if (encryption) refuseUnprintedEncryption(encryption, options);
  const columns = Object.entries(table.columns)
    .filter(([name]) => !tokenColumns.has(name))
    .map(([name, stored]) => {
      const plaintext = Object.hasOwn(encryptedColumns, name) ? encryptedColumns[name] : undefined;
      // An encrypted text column's pin is on its stored `bytes` column too.
      if (typeof stored === "object")
        checkMergeFn(stored, { ...options, path: `${options.path}.columns.${name}` });
      const column = plaintext ?? stored;
      const comment =
        typeof stored === "object" && stored.$comment ? lineComment(stored.$comment) : "";
      let builder = printColumn(column, { ...options, path: `${options.path}.columns.${name}` });
      // An encrypted text column keeps its strategy on the stored `bytes`
      // column (E2EE protocol §1.5): schema.ts declares it on the string.
      if (plaintext && typeof stored === "object" && stored.merge !== undefined)
        builder += `.merge(${JSON.stringify(stored.merge)})`;
      const encryptionOptions = equality.has(name) ? "{ equality: true }" : "";
      const suffix = plaintext ? `.encrypted(${encryptionOptions})` : "";
      return `${comment}${propKey(name)}: ${builder}${suffix},`;
    });
  const fields: string[] = [];
  if (options.relations !== false) {
    for (const [name, rel] of Object.entries(table.relations ?? {})) {
      const comment = rel.$comment ? lineComment(rel.$comment) : "";
      const value =
        "rel" in rel
          ? `s.rel(${JSON.stringify(rel.rel)}, ${JSON.stringify(rel.column)})`
          : `s.reverse(${JSON.stringify(rel.reverse)}, ${JSON.stringify(rel.relation)})`;
      fields.push(`${comment}${propKey(name)}: ${value},`);
    }
  }
  // Computed fields sit among the columns: the type here, the implementation in jazz.computed.ts.
  for (const [name, computed] of Object.entries(table.computed ?? {})) {
    const type = printColumn(computed.type, {
      ...options,
      path: `${options.path}.computed.${name}.type`,
    });
    columns.push(`${propKey(name)}: s.computed(${type}, ${JSON.stringify(computed.from)}),`);
  }
  // Columns stay on one line when they fit (unless a comment needs lines); relations are expanded.
  const columnsText = !columns.length
    ? "{}"
    : columns.some((c) => c.includes("//"))
      ? `{\n${columns.join("\n")}\n}`
      : `{ ${columns.join(" ").replace(/,$/, "")} }`;
  let space: string | undefined;
  if (encryption) {
    space =
      encryption.space === "id"
        ? "id"
        : Object.entries(table.relations ?? {}).find(
            ([, rel]) =>
              "rel" in rel && rel.rel === encryption.scope && rel.column === encryption.space,
          )?.[0];
    if (space === undefined) {
      options.unsupported.push({
        path: `${options.path}.encryption.space`,
        text: encryption.space,
        reason: `the space column needs a forward relation to ${encryption.scope}`,
      });
    }
  }
  const fieldsText = fields.length ? `{\n${fields.join("\n")}\n}` : "{}";
  const args = [columnsText];
  if (fields.length || space !== undefined) args.push(fieldsText);
  if (space !== undefined) args.push(`{ space: ${JSON.stringify(space)} }`);
  let text = `s.table(${args.join(", ")})`;
  const singles = (table.indexes ?? []).filter((i): i is string => typeof i === "string");
  if (singles.length) text += `.indexOnly(${JSON.stringify(singles)})`;
  for (const composite of (table.indexes ?? []).filter((i): i is string[] => Array.isArray(i))) {
    text += `.compositeIndex(${JSON.stringify(composite)})`;
  }
  for (const index of (table.indexes ?? []).filter(
    (i): i is IndexJson => typeof i === "object" && !Array.isArray(i),
  )) {
    text += printIndex(index, options);
  }
  if (table.branchBy?.length) {
    text += `.branchBy(${JSON.stringify(table.branchBy.length === 1 ? table.branchBy[0] : table.branchBy)})`;
  }
  if (table.sharding?.kind === "root") text += ".root()";
  if (table.sharding?.kind === "routed")
    text += `.routedBy(${JSON.stringify(table.sharding.column)})`;
  if (table.history) text += `.history(${JSON.stringify(table.history)})`;
  return text;
}

/** A text, vector or geo index: `.textIndex(…)`, `.vectorIndex(…)`, `.geoIndex(…)`. */
function printIndex(index: IndexJson, options: TablesPrintOptions): string {
  const path = `${options.path}.indexes.${index.name}`;
  const refuse = (text: string, reason: string) => options.unsupported.push({ path, text, reason });
  if (index.serverOnly) refuse("serverOnly", "a serverOnly index, which is not supported yet");
  if (index.$comment) refuse(index.$comment, "a comment on an index");
  const name = JSON.stringify(index.name);
  if ("text" in index) {
    const how = { analyzer: index.analyzer, ...(index.prefix ? { prefix: true } : {}) };
    return `.textIndex(${name}, ${jsLiteral(index.text)}, ${jsLiteral(how)})`;
  }
  if ("vector" in index) {
    if (index.ann !== undefined && index.ann !== "exact")
      refuse(index.ann, "a vector index other than exact");
    const how = { metric: index.metric };
    return `.vectorIndex(${name}, ${JSON.stringify(index.vector)}, ${jsLiteral(how)})`;
  }
  return `.geoIndex(${name}, ${JSON.stringify(index.geo)})`;
}

/** What an encryption entry holds that `s.table` and `.encrypted()` can print. */
const PRINTED_ENTRY_KEYS = new Set(["space", "scope", "columns", "equality"]);
/** Fields represented by the column builder or kept in its snapshot sidecar. */
const PRINTED_COLUMN_KEYS = new Set([
  "type",
  "enum",
  "json",
  "array",
  "optional",
  "default",
  "sealedType",
  "$comment",
]);

/**
 * Whether a column's `sealedType` is the pin `jazz-tools generate` keeps in
 * the snapshot sidecar: an enum whose variants the declared enum extends,
 * with the same nullability. Any other pin would be dropped on regeneration.
 */
function isEnumPin(column: Record<string, unknown>): boolean {
  const sealed = column.sealedType;
  const declared = column.type ?? column;
  if (typeof sealed !== "object" || sealed === null) return false;
  if (typeof declared !== "object" || declared === null) return false;
  return appendsEnumVariants(sealed, declared);
}

/** Report what a table's encryption entry holds that the TS DSL can't declare yet. */
function refuseUnprintedEncryption(
  encryption: NonNullable<TableJson["encryption"]>,
  options: TablesPrintOptions,
): void {
  const at = `${options.path}.encryption`;
  for (const [key, value] of Object.entries(encryption)) {
    if (PRINTED_ENTRY_KEYS.has(key)) continue;
    options.unsupported.push({
      path: `${at}.${key}`,
      text: JSON.stringify(value),
      reason: `Unknown encryption key ${key}. Expected space, scope, columns or equality.`,
    });
  }
  for (const [name, column] of Object.entries(encryption.columns)) {
    if (typeof column !== "object") continue;
    for (const field of Object.keys(column)) {
      if (field === "sealedType" && !isEnumPin(column as Record<string, unknown>)) {
        options.unsupported.push({
          path: `${at}.columns.${name}.${field}`,
          text: JSON.stringify((column as Record<string, unknown>)[field]),
          reason:
            "Printing sealedType is supported only for an encrypted enum whose declared type appends variants to it; `jazz-tools generate` would not keep any other pin",
        });
        continue;
      }
      if (PRINTED_COLUMN_KEYS.has(field)) continue;
      options.unsupported.push({
        path: `${at}.columns.${name}.${field}`,
        text: JSON.stringify((column as Record<string, unknown>)[field]),
        reason: `Unknown encrypted column field ${field}. Expected a type declaration, sealedType or default.`,
      });
    }
  }
}

const SCALARS = new Set([
  "string",
  "int",
  "bigint",
  "float",
  "boolean",
  "timestamp",
  "uuid",
  "bytes",
  "point",
]);

export function printColumn(column: ColumnJson, options: TablesPrintOptions): string {
  if (typeof column === "string") {
    const optional = column.endsWith("?");
    const type = optional ? column.slice(0, -1) : column;
    if (!SCALARS.has(type)) {
      options.unsupported.push({ path: options.path, text: column, reason: `unknown column type` });
      return `s.string()`;
    }
    return `s.${type}()${optional ? ".optional()" : ""}`;
  }
  let text = baseColumn(column, options);
  if (column.references !== undefined) text += `.references(${JSON.stringify(column.references)})`;
  if (column.optional) text += ".optional()";
  if (column.default !== undefined) text += `.default(${printDefault(column, column.default)})`;
  if (column.merge !== undefined) text += `.merge(${JSON.stringify(column.merge)})`;
  if (column.transform !== undefined) {
    const transform = options.transforms?.[column.transform];
    if (!transform) {
      options.unsupported.push({
        path: options.path,
        text: column.transform,
        reason: "an unknown transform",
      });
    } else {
      const view = printColumn(transform.view, {
        ...options,
        path: `transforms.${column.transform}.view`,
      });
      text += `.transform(${JSON.stringify(column.transform)}, ${view})`;
    }
  }
  return text;
}

function baseColumn(column: ColumnObject, options: TablesPrintOptions): string {
  if (column.type !== undefined) return printColumn(column.type, options);
  if (column.enum !== undefined)
    return `s.enum(${column.enum.map((v) => JSON.stringify(v)).join(", ")})`;
  if (column.json !== undefined)
    return column.json === true ? "s.json()" : `s.json(${jsLiteral(column.json)})`;
  if (column.array !== undefined) return `s.array(${printColumn(column.array, options)})`;
  if (column.vector !== undefined) return `s.vector(${column.vector})`;
  options.unsupported.push({
    path: options.path,
    text: JSON.stringify(column),
    reason: "unknown column",
  });
  return "s.string()";
}

/** The merge strategies a merge-function version applies to. */
const TEXT_MERGES = new Set(["text", "markdown", "html"]);

/**
 * A stored column's `mergeFn`. The DSL has no way to declare one: version 1
 * is the default, which `jazz-tools generate` (like the Rust writer) never
 * writes, so it prints as nothing and loads to the same schema. Any other
 * value would be lost, so it is reported rather than dropped.
 */
function checkMergeFn(column: ColumnObject, options: TablesPrintOptions): void {
  const version = column.mergeFn;
  if (version === undefined) return;
  const report = (reason: string) =>
    options.unsupported.push({
      path: `${options.path}.mergeFn`,
      text: JSON.stringify(version),
      reason,
    });
  if (!isMergeFnVersion(version)) {
    report("a merge-function version must be an integer from 1");
  } else if (column.merge === undefined || !TEXT_MERGES.has(column.merge)) {
    report(
      'a merge-function version is only for a column with a text merge strategy ("text", "markdown" or "html")',
    );
  } else if (version !== 1) {
    report(
      "the TS DSL can't declare a merge-function version other than the default 1 yet, so it would be lost",
    );
  }
}

/** A merge-function version: an integer from 1. */
export function isMergeFnVersion(value: unknown): value is number {
  return typeof value === "number" && Number.isInteger(value) && value >= 1;
}

/** A default value: JSON as is; a `bigint` is a decimal string in JSON and a `bigint` in TS. */
export function printDefault(column: ColumnJson, value: unknown): string {
  const type = typeof column === "string" ? column.replace(/\?$/, "") : column.type;
  if (type === "bigint" && typeof value === "string") return `${value}n`;
  // A point's or vector's -0 is a value of its own; JSON.stringify drops its sign.
  if (Array.isArray(value) && value.some((x) => Object.is(x, -0)))
    return `[${value.map((x) => (Object.is(x, -0) ? "-0" : jsLiteral(x))).join(", ")}]`;
  return jsLiteral(value);
}

function lineComment(text: string): string {
  return text
    .split("\n")
    .map((line) => `// ${line}`.trimEnd() + "\n")
    .join("");
}
