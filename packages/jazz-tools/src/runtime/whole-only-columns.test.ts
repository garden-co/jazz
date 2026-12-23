/**
 * `vector` and `point` columns compare only whole (SPEC 20.1): the engine
 * refuses a range, `contains`, a prefix or suffix, and `orderBy` over one on
 * every path TypeScript has to it: queries at the root, through `hopTo`,
 * `gather` and a union, and in an include; and permission rules, refused when
 * they are compiled. (TypeScript has no aggregates.)
 */
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { testApp, testPermissions } from "../testing/index.js";
import { localAccountConfig } from "./testing/account-fixtures.js";
import type { Db } from "./db.js";
import { createDb } from "./default-create-db.js";

const app = testApp({
  tables: {
    places: {
      columns: {
        name: "string",
        raw: "bytes",
        location: "point?",
        embedding: { type: { vector: 2 }, optional: true },
        parentId: "uuid?",
      },
      relations: {
        parent: { rel: "places", column: "parentId" },
        visits: { reverse: "visits", relation: "place" },
      },
    },
    visits: {
      columns: { placeId: "uuid", spot: "point" },
      relations: { place: { rel: "places", column: "placeId" } },
    },
  },
});

/** The builders without their column types, which refuse these operators too. */
const places = app.places as any;
const visits = app.visits as any;
const union = (arms: unknown[]) => (app as any).union(arms);
/** Every place named `a` and its ancestors, or those `start` and `step` pick. */
const gather = (start: object, step: object = {}) =>
  places.gather({
    start,
    step: ({ current }: any) => places.where({ id: current, ...step }).hopTo("parent"),
  });

describe("vector and point columns compare only whole", () => {
  let db: Db;
  beforeAll(async () => {
    db = await createDb({
      ...(await localAccountConfig("whole-only-columns")),
      driver: { type: "memory" },
    });
  });
  afterAll(async () => {
    await db?.shutdown();
  });

  for (const [kind, column, value] of [
    ["point", "location", [13.4, 52.5]],
    ["vector", "embedding", [1, 0]],
  ] as const) {
    /** Each way TypeScript has to filter `places` by `where`. */
    const filtered = (where: object): Record<string, any> => ({
      root: places.where(where),
      hopTo: places.where(where).hopTo("visits"),
      "gather start": gather(where),
      "gather step": gather({ name: "a" }, where),
      "union arm": union([app.places, places.where(where)]),
      include: visits.include({ place: places.where(where) }),
    });

    for (const op of ["gt", "gte", "lt", "lte", "contains", "startsWith", "endsWith"])
      it(`refuses ${op} on a ${kind} in every query that filters`, async () => {
        for (const [path, query] of Object.entries(filtered({ [column]: { [op]: value } })))
          await expect(db.all(query), path).rejects.toThrow(
            op.endsWith("With")
              ? `operand type mismatch: starts/ends with on ${column}`
              : `${kind} column "${column}" does not support "${op}"`,
          );
      });

    it(`refuses orderBy on a ${kind} in every query that orders`, async () => {
      for (const [path, query] of Object.entries({
        root: places.orderBy(column),
        hopTo: visits.hopTo("place").orderBy(column),
        gather: gather({ name: "a" }).orderBy(column),
        union: union([app.places]).orderBy(column),
        "union arm": union([places.orderBy(column).limit(1)]),
        include: visits.include({ place: places.orderBy(column) }),
      }))
        await expect(db.all(query), path).rejects.toThrow(
          `${kind} column "${column}" cannot be used in orderBy`,
        );
    });

    it(`keeps equality on a ${kind} in the same queries`, async () => {
      for (const [path, query] of Object.entries(filtered({ [column]: value })))
        await expect(db.all(query), path).resolves.toEqual([]);
    });

    it(`refuses a permission rule that orders a ${kind} or looks inside it`, () => {
      const compile = (read: string) => () =>
        testPermissions(app, {
          tables: { places: { read }, visits: { read: "true" } },
        });
      const mismatch = /operand type mismatch|doesn't fit this column's type/;
      // Another row's value takes only equality, whatever the column's type.
      const otherRow = /not supported in policies yet|core schema policies only support/;
      for (const op of ["<", "<=", ">", ">=", "contains"]) {
        expect(compile(`${column} ${op} 'a'`), op).toThrow(mismatch);
        expect(compile(`${column} ${op} session.claims.level`), op).toThrow(mismatch);
        expect(compile(`exists(from places as p where p.${column} ${op} 1)`), op).toThrow(mismatch);
        for (const left of ["name", "raw", column]) {
          expect(compile(`exists places(${left} ${op} this.${column})`), op).toThrow(otherRow);
          expect(
            compile(`exists(from places as p where p.${left} ${op} outer.${column})`),
            op,
          ).toThrow(otherRow);
        }
      }
      for (const rule of [
        `${column} != null`,
        `exists places(${column} = this.${column})`,
        `exists(from places as p where p.${column} = outer.${column})`,
      ])
        expect(compile(rule), rule).not.toThrow();
    });
  }
});
