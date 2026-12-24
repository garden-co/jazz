/**
 * `vector` columns filter whole (SPEC 20.1): `eq`, `ne`, `in` and `notIn`
 * take a `Float32Array` or an array of numbers alike, typed and at run time.
 */
import { afterEach, describe, expect, it } from "vitest";
import { testApp } from "../testing/test-app.js";
import { localAccountConfig } from "./testing/account-fixtures.js";
import type { Db } from "./db.js";
import { createDb } from "./default-create-db.js";

const app = testApp({
  tables: {
    items: {
      columns: {
        name: "string",
        embedding: { vector: 2 },
      },
    },
  },
});

describe("vector where", () => {
  let db: Db | undefined;
  afterEach(async () => {
    await db?.shutdown();
    db = undefined;
  });

  it("takes number[] as well as Float32Array for eq, ne, in and notIn", async () => {
    db = await createDb({
      ...(await localAccountConfig("vector-where")),
      driver: { type: "memory" },
    });
    const { value: a } = db.insert(app.items, { name: "a", embedding: new Float32Array([1, 0]) });
    const { value: b } = db.insert(app.items, { name: "b", embedding: new Float32Array([0, 1]) });
    const ids = async (query: ReturnType<typeof app.items.where>) =>
      (await db!.all(query)).map((row) => row.id);
    expect(await ids(app.items.where({ embedding: [1, 0] }))).toEqual([a.id]);
    expect(await ids(app.items.where({ embedding: { eq: [1, 0] } }))).toEqual([a.id]);
    expect(await ids(app.items.where({ embedding: { eq: new Float32Array([1, 0]) } }))).toEqual([
      a.id,
    ]);
    expect(await ids(app.items.where({ embedding: { ne: [1, 0] } }))).toEqual([b.id]);
    expect(await ids(app.items.where({ embedding: { in: [[0, 1]] } }))).toEqual([b.id]);
    expect(
      await ids(app.items.where({ embedding: { notIn: [new Float32Array([0, 1])] } })),
    ).toEqual([a.id]);
  });

  it("compares -0 bit for bit in a number[] as in a Float32Array", async () => {
    db = await createDb({
      ...(await localAccountConfig("vector-where-negative-zero")),
      driver: { type: "memory" },
    });
    const { value: minus } = db.insert(app.items, {
      name: "minus",
      embedding: new Float32Array([-0, 1]),
    });
    const { value: plus } = db.insert(app.items, {
      name: "plus",
      embedding: new Float32Array([0, 1]),
    });
    const ids = async (query: ReturnType<typeof app.items.where>) =>
      (await db!.all(query)).map((row) => row.id);
    for (const vector of [[-0, 1], new Float32Array([-0, 1])]) {
      expect(await ids(app.items.where({ embedding: vector }))).toEqual([minus.id]);
      expect(await ids(app.items.where({ embedding: { eq: vector } }))).toEqual([minus.id]);
      expect(await ids(app.items.where({ embedding: { ne: vector } }))).toEqual([plus.id]);
      expect(await ids(app.items.where({ embedding: { in: [vector] } }))).toEqual([minus.id]);
      expect(await ids(app.items.where({ embedding: { notIn: [vector] } }))).toEqual([plus.id]);
    }
  });

  it("refuses a number[] that is no vector of the column, saying why", async () => {
    db = await createDb({
      ...(await localAccountConfig("vector-where-refusals")),
      driver: { type: "memory" },
    });
    await expect(db.all(app.items.where({ embedding: [1, 0, 0] }))).rejects.toThrow(
      "has 3 elements, expected 2",
    );
    await expect(db.all(app.items.where({ embedding: { eq: [1, 1e300] } }))).rejects.toThrow(
      "outside float32 range",
    );
  });
});
