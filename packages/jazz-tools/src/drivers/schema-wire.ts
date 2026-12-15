import type { WasmSchema } from "./types.js";
import type { ClientMigrations } from "../runtime/client-migrations.js";
import { isRecord } from "../runtime/util.js";

interface RuntimeSchemaEnvelope {
  __jazzRuntimeSchema: 1;
  schema: WasmSchema;
  loadedPolicyBundle: boolean;
}

interface SerializeRuntimeSchemaOptions {
  loadedPolicyBundle?: boolean;
}

const runtimeSchemaCacheKeys = new WeakMap<WasmSchema, Map<boolean, string>>();

export function normalizeRuntimeSchema(schema: unknown): WasmSchema {
  if (schema instanceof Map) {
    return Object.fromEntries(schema.entries()) as WasmSchema;
  }
  if (!isRecord(schema)) {
    throw new Error("Invalid runtime schema value.");
  }
  return schema as WasmSchema;
}

/**
 * Schemas can contain values that JSON.stringify cannot serialize directly:
 * Uint8Array defaults become regular arrays, and BigInt defaults become
 * decimal strings.
 */
export function runtimeSchemaJsonReplacer(key: string, value: unknown): unknown {
  if (value instanceof Uint8Array) {
    return Array.from(value);
  }
  if (typeof value === "bigint") {
    return value.toString();
  }
  if (typeof value === "number" && !Number.isFinite(value)) {
    throw new Error(`Cannot serialize non-finite number in schema JSON (key "${key}"): ${value}.`);
  }
  return value;
}

function sortSchemaTables(schema: WasmSchema): WasmSchema {
  return Object.fromEntries(
    Object.keys(schema)
      .sort()
      .map((tableName) => [tableName, schema[tableName]]),
  ) as WasmSchema;
}

/**
 * Serialize the developer-authored schema AST for Rust compilation, with the
 * migrations the app ships if it attaches them.
 */
export function serializeSchemaSource(
  schema: WasmSchema,
  migrations?: ClientMigrations,
  encryptionBindings?: string,
  addCreatorAsMember?: boolean,
): string {
  return JSON.stringify(
    {
      tables: sortSchemaTables(schema),
      ...(migrations ? { migrations } : {}),
      ...(encryptionBindings === undefined ? {} : { encryptionBindings }),
      ...(addCreatorAsMember === false ? { addCreatorAsMember } : {}),
    },
    runtimeSchemaJsonReplacer,
  );
}

export function serializeRuntimeSchema(
  schema: WasmSchema,
  options?: SerializeRuntimeSchemaOptions,
): string {
  const envelope: RuntimeSchemaEnvelope = {
    __jazzRuntimeSchema: 1,
    schema: sortSchemaTables(schema),
    loadedPolicyBundle: options?.loadedPolicyBundle ?? false,
  };
  return JSON.stringify(envelope, runtimeSchemaJsonReplacer);
}

export function getRuntimeSchemaCacheKey(
  schema: WasmSchema,
  options?: SerializeRuntimeSchemaOptions,
): string {
  const loadedPolicyBundle = options?.loadedPolicyBundle ?? false;
  let keysByPolicyBundle = runtimeSchemaCacheKeys.get(schema);

  if (!keysByPolicyBundle) {
    keysByPolicyBundle = new Map();
    runtimeSchemaCacheKeys.set(schema, keysByPolicyBundle);
  }

  const cached = keysByPolicyBundle.get(loadedPolicyBundle);
  if (cached !== undefined) {
    return cached;
  }

  const key = serializeRuntimeSchema(schema, options);
  keysByPolicyBundle.set(loadedPolicyBundle, key);
  return key;
}

const workerAdmissionSchemaKeys = new WeakMap<WasmSchema, string>();

/**
 * The schema key a browser tab's shared-worker admission compares (the
 * fingerprint's `schemaHash`, see `compareRuntimeAdmission`): the runtime
 * schema without its indexes (`indexed_columns`, `composite_indexes`). Tabs
 * of two builds that differ only in indexes store and govern rows alike, so
 * they share the worker's store instead of one waiting for, or reloading
 * away from, the other: the worker first admits the joining build's schema
 * beside its own, which builds that build's indexes (see
 * `admitSiblingBuild`), and falls back to ordering the builds if the store
 * refuses it.
 */
export function getWorkerAdmissionSchemaKey(schema: WasmSchema): string {
  const cached = workerAdmissionSchemaKeys.get(schema);
  if (cached !== undefined) return cached;
  const withoutIndexes = Object.fromEntries(
    Object.entries(schema).map(([name, table]) => {
      const { indexed_columns: _single, composite_indexes: _composite, ...rest } = table;
      return [name, rest];
    }),
  ) as WasmSchema;
  const key = serializeRuntimeSchema(withoutIndexes);
  workerAdmissionSchemaKeys.set(schema, key);
  return key;
}
