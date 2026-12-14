import { afterEach, describe, expect, it, vi } from "vitest";
import type { WasmSchema } from "./types.js";
import {
  getRuntimeSchemaCacheKey,
  getWorkerAdmissionSchemaKey,
  serializeRuntimeSchema,
} from "./schema-wire.js";

afterEach(() => {
  vi.restoreAllMocks();
});

describe("serializeRuntimeSchema", () => {
  it("wraps runtime schema payloads and serializes Bytea defaults as JSON arrays", () => {
    const schema: WasmSchema = {
      files: {
        columns: [
          {
            name: "payload",
            column_type: { type: "Bytea" },
            nullable: false,
            default: { type: "Bytea", value: new Uint8Array([0, 1, 255]) },
          },
        ],
      },
    };

    expect(JSON.parse(serializeRuntimeSchema(schema))).toEqual({
      __jazzRuntimeSchema: 1,
      schema: {
        files: {
          columns: [
            {
              name: "payload",
              column_type: { type: "Bytea" },
              nullable: false,
              default: { type: "Bytea", value: [0, 1, 255] },
            },
          ],
        },
      },
      loadedPolicyBundle: false,
    });
  });

  it("serializes BigInt defaults as decimal strings", () => {
    const schema: WasmSchema = {
      counters: {
        columns: [
          {
            name: "largeCount",
            column_type: { type: "BigInt" },
            nullable: false,
            default: { type: "BigInt", value: 9007199254740993n },
          },
        ],
      },
    };

    expect(JSON.parse(serializeRuntimeSchema(schema))).toMatchObject({
      schema: {
        counters: {
          columns: [
            {
              default: { type: "BigInt", value: "9007199254740993" },
            },
          ],
        },
      },
    });
  });

  it.each([NaN, Infinity, -Infinity])("rejects non-finite Double defaults (%s)", (value) => {
    const schema: WasmSchema = {
      values: {
        columns: [
          {
            name: "amount",
            column_type: { type: "Double" },
            nullable: false,
            default: { type: "Double", value },
          },
        ],
      },
    };

    expect(() => serializeRuntimeSchema(schema)).toThrow(/non-finite number/i);
  });

  it("preserves Null and finite Double defaults", () => {
    const schema: WasmSchema = {
      values: {
        columns: [
          {
            name: "nullValue",
            column_type: { type: "Double" },
            nullable: true,
            default: { type: "Null" },
          },
          {
            name: "finiteValue",
            column_type: { type: "Double" },
            nullable: false,
            default: { type: "Double", value: 1.25 },
          },
        ],
      },
    };

    expect(JSON.parse(serializeRuntimeSchema(schema)).schema).toEqual(schema);
  });

  it("marks loaded policy bundles explicitly", () => {
    const schema: WasmSchema = {};

    expect(JSON.parse(serializeRuntimeSchema(schema, { loadedPolicyBundle: true }))).toMatchObject({
      __jazzRuntimeSchema: 1,
      schema: {},
      loadedPolicyBundle: true,
    });
  });

  it("canonicalizes table order while preserving column order", () => {
    const projects = {
      columns: [{ name: "name", column_type: { type: "Text" as const }, nullable: false }],
    };
    const todos = {
      columns: [
        { name: "title", column_type: { type: "Text" as const }, nullable: false },
        { name: "done", column_type: { type: "Boolean" as const }, nullable: false },
      ],
    };

    const projectsFirst = serializeRuntimeSchema({ projects, todos });
    const todosFirst = serializeRuntimeSchema({ todos, projects });
    const reorderedColumns = serializeRuntimeSchema({
      projects,
      todos: { columns: [...todos.columns].reverse() },
    });

    expect(todosFirst).toBe(projectsFirst);
    expect(reorderedColumns).not.toBe(projectsFirst);
  });

  it("memoizes cache keys by runtime schema identity", () => {
    const schema: WasmSchema = {
      todos: {
        columns: [{ name: "title", column_type: { type: "Text" }, nullable: false }],
      },
    };
    const stringify = vi.spyOn(JSON, "stringify");

    const first = getRuntimeSchemaCacheKey(schema);
    const second = getRuntimeSchemaCacheKey(schema);

    expect(second).toBe(first);
    expect(stringify).toHaveBeenCalledTimes(1);
  });

  it("keeps loaded policy bundle cache keys distinct for the same schema", () => {
    const schema: WasmSchema = {};
    const stringify = vi.spyOn(JSON, "stringify");

    const unloaded = getRuntimeSchemaCacheKey(schema);
    const loaded = getRuntimeSchemaCacheKey(schema, { loadedPolicyBundle: true });

    expect(loaded).not.toBe(unloaded);
    expect(JSON.parse(unloaded)).toMatchObject({ loadedPolicyBundle: false });
    expect(JSON.parse(loaded)).toMatchObject({ loadedPolicyBundle: true });
    expect(stringify).toHaveBeenCalledTimes(2);
  });
});

describe("getWorkerAdmissionSchemaKey", () => {
  const notes = (table: Partial<WasmSchema[string]> = {}): WasmSchema => ({
    notes: {
      columns: [
        { name: "title", column_type: { type: "Text" }, nullable: false },
        { name: "rank", column_type: { type: "Integer" }, nullable: false },
      ],
      ...table,
    },
  });

  it("ignores indexes, single-column and composite, which store rows alike", () => {
    const plain = getWorkerAdmissionSchemaKey(notes());
    expect(getWorkerAdmissionSchemaKey(notes({ indexed_columns: ["title"] }))).toBe(plain);
    expect(getWorkerAdmissionSchemaKey(notes({ composite_indexes: [["title", "rank"]] }))).toBe(
      plain,
    );
    // The full runtime key still tells them apart.
    expect(getRuntimeSchemaCacheKey(notes({ composite_indexes: [["title", "rank"]] }))).not.toBe(
      getRuntimeSchemaCacheKey(notes()),
    );
  });

  it("keeps everything else: columns and policies", () => {
    const plain = getWorkerAdmissionSchemaKey(notes());
    const withColumn = notes();
    withColumn.notes!.columns.push({ name: "body", column_type: { type: "Text" }, nullable: true });
    expect(getWorkerAdmissionSchemaKey(withColumn)).not.toBe(plain);
    expect(
      getWorkerAdmissionSchemaKey(
        notes({ policies: { select: { using: { type: "False" } } } } as never),
      ),
    ).not.toBe(plain);
  });

  it("leaves the schema it is given untouched", () => {
    const schema = notes({ indexed_columns: ["title"] });
    getWorkerAdmissionSchemaKey(schema);
    expect(schema.notes!.indexed_columns).toEqual(["title"]);
    const composite = notes({ composite_indexes: [["title", "rank"]] });
    getWorkerAdmissionSchemaKey(composite);
    expect(composite.notes!.composite_indexes).toEqual([["title", "rank"]]);
  });
});
