import { columnTypeSignature } from "../runtime/schema-metadata.js";
import { structuralValuesEqual } from "../runtime/structural-values.js";
import type { ColumnDescriptor, SpecialisedIndex, WasmSchema } from "../drivers/types.js";

const SHORT_SCHEMA_HASH_LENGTH = 12;

function normalizeSchemaHashInput(hash: string, label: string): string {
  const normalized = hash.trim().toLowerCase();
  if (!/^[0-9a-f]{12,64}$/.test(normalized)) {
    throw new Error(`${label} must be a 12-64 character lowercase hex schema hash.`);
  }
  return normalized;
}

export function shortSchemaHash(hash: string): string {
  return normalizeSchemaHashInput(hash, "schema hash").slice(0, SHORT_SCHEMA_HASH_LENGTH);
}

function columnsEqual(left: ColumnDescriptor, right: ColumnDescriptor): boolean {
  return (
    left.name === right.name &&
    left.nullable === right.nullable &&
    left.references === right.references &&
    left.merge_strategy === right.merge_strategy &&
    structuralValuesEqual(left.default, right.default) &&
    columnTypeSignature(left.column_type) === columnTypeSignature(right.column_type)
  );
}

function indexedColumnsEqual(
  left: readonly string[] | undefined,
  right: readonly string[] | undefined,
): boolean {
  if (!left && !right) {
    return true;
  }
  if (!left || !right || left.length !== right.length) {
    return false;
  }

  const leftColumns = [...left].sort();
  const rightColumns = [...right].sort();
  return leftColumns.every((column, index) => column === rightColumns[index]);
}

function compositeIndexesEqual(
  left: readonly (readonly string[])[] | undefined,
  right: readonly (readonly string[])[] | undefined,
): boolean {
  const a = (left ?? []).map((columns) => JSON.stringify(columns)).sort();
  const b = (right ?? []).map((columns) => JSON.stringify(columns)).sort();
  return a.length === b.length && a.every((index, position) => index === b[position]);
}

/** The same specialised indexes, in any order (they are kept by name). */
function specialisedIndexesEqual(
  left: readonly SpecialisedIndex[] | undefined,
  right: readonly SpecialisedIndex[] | undefined,
): boolean {
  const canonical = (indexes: readonly SpecialisedIndex[] | undefined) =>
    (indexes ?? [])
      .map((index) => [index.name, canonicalJson(index)] as const)
      .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
      .map(([, json]) => json);
  const a = canonical(left);
  const b = canonical(right);
  return a.length === b.length && a.every((index, position) => index === b[position]);
}

/** JSON with object keys sorted, so key order never matters. */
function canonicalJson(value: unknown): string {
  return JSON.stringify(value, (_key, inner: unknown) =>
    inner && typeof inner === "object" && !Array.isArray(inner)
      ? Object.fromEntries(
          Object.entries(inner as Record<string, unknown>).sort(([a], [b]) =>
            a < b ? -1 : a > b ? 1 : 0,
          ),
        )
      : inner,
  );
}

function tableSchemasEqual(
  left: WasmSchema[string] | undefined,
  right: WasmSchema[string] | undefined,
): boolean {
  if (!left || !right) {
    return false;
  }

  if (left.columns.length !== right.columns.length) {
    return false;
  }

  if (!indexedColumnsEqual(left.indexed_columns, right.indexed_columns)) {
    return false;
  }
  if (!compositeIndexesEqual(left.composite_indexes, right.composite_indexes)) {
    return false;
  }
  if (!indexedColumnsEqual(left.branchBy, right.branchBy)) {
    return false;
  }
  if (left.sharding?.kind !== right.sharding?.kind) return false;
  if (
    left.sharding?.kind === "routed" &&
    right.sharding?.kind === "routed" &&
    (left.sharding.column !== right.sharding.column || left.sharding.root !== right.sharding.root)
  )
    return false;
  if (left.history !== right.history) {
    return false;
  }
  if (!specialisedIndexesEqual(left.specialised_indexes, right.specialised_indexes)) {
    return false;
  }

  const leftColumns = [...left.columns].sort((a, b) => a.name.localeCompare(b.name));
  const rightColumns = [...right.columns].sort((a, b) => a.name.localeCompare(b.name));

  return leftColumns.every((column, index) => columnsEqual(column, rightColumns[index]!));
}

export function wasmSchemasEqual(left: WasmSchema, right: WasmSchema): boolean {
  const leftTableNames = Object.keys(left).sort();
  const rightTableNames = Object.keys(right).sort();

  if (leftTableNames.length !== rightTableNames.length) {
    return false;
  }

  return leftTableNames.every((tableName, index) => {
    if (tableName !== rightTableNames[index]) {
      return false;
    }
    return tableSchemasEqual(left[tableName], right[tableName]);
  });
}
