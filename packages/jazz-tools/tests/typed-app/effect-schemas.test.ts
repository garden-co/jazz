// jazz.effect.generated.ts's Schemas decode what jazz.generated.ts's types
// and `insert` accept (apps/effect-schema). effect-schemas.typecheck.ts
// checks the types; this checks the values.
import { Schema } from "effect";
import { describe, expect, it } from "vitest";
import type * as Ts from "./apps/effect-schema/jazz.generated.js";
import * as Effect from "./apps/effect-schema/jazz.effect.generated.js";

/** A `ThingInsert` with only the fields an insert needs. */
const required = {
  text: "hi",
  int: 1,
  float: 1.5,
  big: 2n,
  flag: true,
  at: new Date("2026-01-02T03:04:05.678Z"),
  blob: new Uint8Array([1, 2]),
  ownerId: "o1",
  coOwnerIds: [],
  counter: 0,
  tags: [],
  body: "",
  statuses: ["a"],
  data: { any: ["json"] },
  nested: [[1.5]],
  shouted: "HI",
  stamp: "s",
  point: { x: 1, y: 2 },
  either: "x",
  counts: { a: 1 },
  open: { kind: "open" },
  level: null,
  anything: 1,
} satisfies Ts.ThingInsert;

const decodeInsert = Schema.decodeUnknownSync(Effect.ThingInsert);

describe("Effect insert Schemas", () => {
  it("leave out the fields an insert may leave out", () => {
    expect(decodeInsert(required)).toEqual(required);
  });

  it("take those fields present but undefined, as the TS type and insert do", () => {
    const maybe = (cond: boolean) => (cond ? "x" : undefined);
    const insert = {
      ...required,
      maybeText: maybe(false),
      reviewerId: undefined,
      optionalInt: undefined,
      defaultedFloat: undefined,
      defaultedNull: undefined,
      status: undefined,
      maybeStatus: undefined,
      maybeData: undefined,
      maybeShouted: undefined,
      pair: undefined,
      point: { x: 1, y: 2, label: undefined },
    } satisfies Ts.ThingInsert;
    expect(decodeInsert(insert)).toEqual(insert);
  });

  it("still refuse undefined for a field an insert needs", () => {
    expect(() => decodeInsert({ ...required, text: undefined })).toThrow();
  });

  it("refuse an int column's value that isn't a signed 32-bit integer", () => {
    expect(decodeInsert({ ...required, int: -(2 ** 31) }).int).toBe(-(2 ** 31));
    expect(() => decodeInsert({ ...required, int: 1.5 })).toThrow(/integer/);
    expect(() => decodeInsert({ ...required, int: 2 ** 31 })).toThrow();
    expect(() => decodeInsert({ ...required, optionalInt: 0.5 })).toThrow(/integer/);
    // A float column takes any number.
    expect(decodeInsert({ ...required, float: 0.5 }).float).toBe(0.5);
  });

  it("refuse a JSON Schema integer that isn't one", () => {
    expect(decodeInsert({ ...required, pair: ["a", 1] }).pair).toEqual(["a", 1]);
    expect(() => decodeInsert({ ...required, pair: ["a", 1.5] })).toThrow();
  });
});

describe("Effect row Schemas", () => {
  it("drop the keys a row has beyond its columns and computed fields", () => {
    const row = {
      ...required,
      id: "t1",
      maybeText: null,
      reviewerId: null,
      optionalInt: null,
      defaultedFloat: 1.5,
      defaultedNull: null,
      status: "todo",
      maybeStatus: null,
      maybeData: null,
      maybeShouted: null,
      pair: null,
      summary: "hi 1",
      maybeLabel: "x",
      score: null,
      shape: { w: 1 },
    } satisfies Ts.Thing;
    const decoded = Schema.decodeUnknownSync(Effect.Thing)({
      ...row,
      owner: { id: "o1", name: "Ann" },
      $createdAt: new Date(),
    });
    expect(decoded).toEqual(row);
  });
});
