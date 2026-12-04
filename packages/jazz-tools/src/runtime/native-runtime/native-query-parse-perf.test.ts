import { afterEach, describe, expect, it, vi } from "vitest";
import type { WasmSchema } from "../../drivers/types.js";
import {
  NativeRuntimeAdapter,
  addNestedOuterColumnsInPlace,
  encodeQueryJson,
  parseRuntimeQuery,
} from "./native-runtime-adapter.js";

const TEST_AUTHOR = new TextEncoder().encode('["urn:jazz:test","perf"]');

const schema: WasmSchema = {
  workspaces: {
    columns: [{ name: "name", column_type: { type: "Text" }, nullable: false }],
  },
  items: {
    columns: [
      { name: "title", column_type: { type: "Text" }, nullable: false },
      { name: "workspaceId", column_type: { type: "Uuid" }, nullable: false },
      { name: "count", column_type: { type: "BigInt" }, nullable: false },
    ],
  },
  comments: {
    columns: [
      { name: "itemId", column_type: { type: "Uuid" }, nullable: false },
      { name: "body", column_type: { type: "Text" }, nullable: false },
    ],
  },
};

function makeFakeDb(overrides: Record<string, unknown> = {}) {
  return {
    all: () => Uint8Array.of(0, 0),
    subscribe: () => ({ close: () => undefined }),
    tick: () => undefined,
    close: () => undefined,
    setTickScheduler: () => undefined,
    ...overrides,
  };
}

describe("NativeRuntimeAdapter single-parse query handling", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("parses queryJson once in query() and createSubscription() without re-stringifying", async () => {
    const runtime = NativeRuntimeAdapter.fromDb(
      makeFakeDb() as never,
      schema,
      new Uint8Array(16),
      TEST_AUTHOR,
      1,
      true,
    );
    try {
      const flatQuery = JSON.stringify({
        table: "items",
        conditions: [],
        array_subqueries: [],
      });
      const parseSpy = vi.spyOn(JSON, "parse");
      const stringifySpy = vi.spyOn(JSON, "stringify");

      await runtime.query(flatQuery, null, "local-first");
      expect(parseSpy).toHaveBeenCalledTimes(1);
      expect(stringifySpy).not.toHaveBeenCalled();

      parseSpy.mockClear();
      stringifySpy.mockClear();

      const handle = runtime.createSubscription(flatQuery, null, "local-first");
      runtime.unsubscribe(handle);
      expect(parseSpy).toHaveBeenCalledTimes(1);
      expect(stringifySpy).not.toHaveBeenCalled();
    } finally {
      await runtime.close();
    }
  });

  it("injects nested subquery outer columns in place without re-stringifying queryJson", async () => {
    let encodedQuery: Uint8Array | undefined;
    const runtime = NativeRuntimeAdapter.fromDb(
      makeFakeDb({
        all: (query: Uint8Array) => {
          encodedQuery = query;
          // Empty relation snapshot (0 rows, 0 nested relations)
          return Uint8Array.of(0, 0);
        },
      }) as never,
      schema,
      new Uint8Array(16),
      TEST_AUTHOR,
      1,
      true,
    );
    try {
      const nestedQuery = JSON.stringify({
        table: "workspaces",
        conditions: [],
        array_subqueries: [
          {
            column_name: "items",
            table: "items",
            inner_column: "workspaceId",
            outer_column: "id",
            select_columns: ["title"],
            nested_arrays: [
              {
                column_name: "comments",
                table: "comments",
                inner_column: "itemId",
                outer_column: "items.id",
              },
            ],
          },
        ],
      });

      const parseSpy = vi.spyOn(JSON, "parse");
      const stringifySpy = vi.spyOn(JSON, "stringify");

      await runtime.query(nestedQuery, null, "local-first");
      expect(parseSpy).toHaveBeenCalledTimes(1);
      expect(stringifySpy).not.toHaveBeenCalled();

      // Verify the injected outer column (`id`) was encoded identically to
      // mutating the parsed object and running encodeQueryJson.
      parseSpy.mockRestore();
      stringifySpy.mockRestore();
      const expected = parseRuntimeQuery(nestedQuery);
      expect(addNestedOuterColumnsInPlace(expected)).toBe(true);
      expect(addNestedOuterColumnsInPlace(expected)).toBe(false);
      expect(encodedQuery).toEqual(encodeQueryJson(JSON.stringify(expected), schema));
    } finally {
      await runtime.close();
    }
  });

  it("still refuses $canRead permission introspection and preserves lossless relation_ir numbers", async () => {
    const runtime = NativeRuntimeAdapter.fromDb(
      makeFakeDb() as never,
      schema,
      new Uint8Array(16),
      TEST_AUTHOR,
      1,
      true,
    );
    try {
      const badQuery = JSON.stringify({
        table: "items",
        select_columns: ["id", "$canRead"],
        conditions: [],
        array_subqueries: [],
      });
      await expect(runtime.query(badQuery, null, "local-first")).rejects.toThrow(
        /permission-introspection/,
      );

      // Large integer literal in relation_ir survives lossless parsing.
      const relQuery = JSON.stringify({
        table: "items",
        array_subqueries: [],
        relation_ir: {
          Filter: {
            input: { TableScan: { table: "items" } },
            predicate: {
              Cmp: {
                left: { column: "count" },
                op: "Eq",
                right: { Literal: { BigInt: "9007199254740993" } },
              },
            },
          },
        },
      });
      await expect(runtime.query(relQuery, null, "local-first")).resolves.toEqual([]);
    } finally {
      await runtime.close();
    }
  });
});
