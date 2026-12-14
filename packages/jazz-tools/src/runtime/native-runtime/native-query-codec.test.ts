import { readFileSync } from "node:fs";

import { describe, expect, it } from "vitest";
import { encodeQueryJson } from "./native-runtime-adapter.js";

import {
  queryWithPredicates,
  type QueryArraySubquery,
  type QueryOrder,
  type QueryPartialSelect,
} from "./native-codec.js";

type NativeQueryCodecFixture = {
  cases: Array<{ name: string; query_hex: string }>;
};

describe("native query codec", () => {
  it("encodes the cursor request accepted by the Rust planner", () => {
    const fixture = JSON.parse(
      readFileSync(
        new URL("../../../../../crates/jazz/fixtures/cursor_query_v1.json", import.meta.url),
        "utf8",
      ),
    );
    const bytes = queryWithPredicates("tasks", [], {
      orderBy: [{ column: "rank", direction: "Asc" }],
      after: fixture.after,
    });
    expect(bytesToHex(bytes)).toBe(fixture.query_hex);
    const request = {
      table: "tasks",
      order_by: [{ column: "rank", direction: "Asc" }],
      after: fixture.after,
      limit: 25,
    };
    expect(bytesToHex(encodeQueryJson(JSON.stringify(request), {}))).toBe(
      fixture.limited_query_hex,
    );
  });

  it("pins forward, reverse, nested, projected, required and partial query layouts", () => {
    const fixture = nativeQueryCodecFixture();
    for (const [name, table, arraySubqueries, select, orderBy, relation, partial] of queryCases()) {
      const expected = fixture.cases.find((candidate) => candidate.name === name);
      expect(expected, `${name} fixture is present`).toBeDefined();
      expect(
        bytesToHex(
          queryWithPredicates(table, [], {
            arraySubqueries,
            select,
            orderBy,
            relation,
            partial,
          }),
        ),
      ).toBe(expected!.query_hex);
    }
  });

  it("pins the text prefix/suffix predicate tags (flat 13/14, relation 11/12)", () => {
    const fixture = nativeQueryCodecFixture();
    const text = (value: string) => ({ type: "Text" as const, value });
    const column = { column: "name" };
    const cases: Array<[string, Uint8Array]> = [
      [
        "text_affix_flat_predicates",
        queryWithPredicates("people", [
          { column: "name", op: "StartsWith", value: text("Ann") },
          { column: "name", op: "EndsWith", value: text("é") },
        ]),
      ],
      [
        "text_affix_relation_predicates",
        queryWithPredicates("people", [], {
          relation: {
            Filter: {
              input: { TableScan: { table: "people" } },
              predicate: {
                Or: [
                  { StartsWith: { left: column, right: { Literal: "Ann" } } },
                  { EndsWith: { left: column, right: { Literal: "é" } } },
                ],
              },
            },
          },
        }),
      ],
    ];
    for (const [name, bytes] of cases) {
      const expected = fixture.cases.find((candidate) => candidate.name === name);
      expect(expected, `${name} fixture is present`).toBeDefined();
      expect(bytesToHex(bytes), name).toBe(expected!.query_hex);
    }
  });

  it.each([
    ["limit", -1],
    ["limit", Number.NaN],
    ["limit", 1.5],
    ["limit", Number.MAX_SAFE_INTEGER + 1],
    ["offset", -1],
    ["offset", Number.NaN],
    ["offset", 1.5],
    ["offset", Number.MAX_SAFE_INTEGER + 1],
  ] as const)("rejects an invalid array subquery %s of %s", (field, value) => {
    expect(() =>
      queryWithPredicates("teams", [], {
        arraySubqueries: [
          {
            columnName: "participants",
            table: "participants",
            innerColumn: "team_id",
            outerColumn: "id",
            limit: field === "limit" ? value : 2,
            offset: field === "offset" ? value : 0,
          },
        ],
      }),
    ).toThrow(`array subquery participants ${field} must be a non-negative safe integer`);
  });
});

function queryCases(): Array<
  [
    string,
    string,
    QueryArraySubquery[],
    string[] | undefined,
    QueryOrder[],
    unknown?,
    QueryPartialSelect[]?,
  ]
> {
  return [
    [
      "partial_selects_bytes_text_json",
      "documents",
      [],
      ["payload", "body", "title", "metadata"],
      [],
      undefined,
      [
        { column: "payload", kind: "bytes", from: 70_001, to: 70_005 },
        { column: "body", kind: "text_utf16", from: 300, to: 302 },
        { column: "title", kind: "text_utf8", from: 4, to: 9 },
        { column: "metadata", kind: "json_pointer", at: "/nested/answer" },
      ],
    ],
    [
      "forward_include_projected_optional",
      "accounts",
      [
        {
          columnName: "entries",
          table: "entries",
          innerColumn: "account_id",
          outerColumn: "id",
          select: ["label"],
          orderBy: [{ column: "label", direction: "Asc" }],
          limit: 3,
          offset: 1,
        },
      ],
      ["label"],
      [{ column: "label", direction: "Asc" }],
    ],
    [
      "reverse_include_required_nested_projection",
      "groups",
      [
        {
          columnName: "members",
          table: "members",
          innerColumn: "group_id",
          outerColumn: "id",
          filters: [
            {
              column: "state",
              op: "Eq",
              value: { type: "Text", value: "active" },
            },
          ],
          select: ["name"],
          limit: 4,
          requirement: "AtLeastOne",
          nestedArrays: [
            {
              columnName: "notes",
              table: "notes",
              innerColumn: "member_id",
              outerColumn: "id",
              select: ["body"],
              limit: 2,
              requirement: "MatchCorrelationCardinality",
            },
          ],
        },
      ],
      undefined,
      [],
    ],
    [
      "unbounded_reverse_include_with_offset",
      "teams",
      [
        {
          columnName: "participants",
          table: "participants",
          innerColumn: "team_id",
          outerColumn: "id",
          offset: 2,
        },
      ],
      undefined,
      [],
    ],
    [
      "labeled_union_relation_json_literal",
      "todos",
      [],
      undefined,
      [],
      {
        Limit: {
          input: {
            Union: {
              inputs: [
                {
                  label: "first",
                  input: { TableScan: { table: "todos", alias: "left" } },
                },
                {
                  label: "second",
                  input: {
                    Filter: {
                      input: { TableScan: { table: "todos" } },
                      predicate: {
                        Cmp: {
                          left: { scope: "todos", column: "metadata" },
                          op: "Eq",
                          right: {
                            Literal: {
                              type: "Json",
                              value: { nested: [true, null, 7] },
                            },
                          },
                        },
                      },
                    },
                  },
                },
              ],
            },
          },
          limit: 1,
        },
      },
    ],
  ];
}

function nativeQueryCodecFixture(): NativeQueryCodecFixture {
  return JSON.parse(
    readFileSync(
      new URL("../../../../../crates/jazz/fixtures/native_query_codec.json", import.meta.url),
      "utf8",
    ),
  ) as NativeQueryCodecFixture;
}

function bytesToHex(bytes: Uint8Array): string {
  return Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("");
}
